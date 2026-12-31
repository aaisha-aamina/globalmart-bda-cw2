"""Task 2.1: send simulated shopping events to Azure Event Hubs.

THESE EVENTS ARE SIMULATED. The Kaggle file has no clicks and no times.
- From Kaggle:  product_id, category, metric_value (from satisfaction).
- Simulated:    event_id, event_type, latency_ms, event_timestamp, and the
                order of the products. All but the start time come from the
                seed, so each replay sends the same events in the same order.
- Time rule:    event_timestamp = replay start (UTC) + event number / rate.
                The replay start is saved in replay_log.jsonl.

Try it without Azure:  python phase2_streaming/producer.py --dry-run
Send for 5 minutes:    python phase2_streaming/producer.py --minutes 5
Stop early:            press Ctrl+C once
"""
import argparse
import asyncio
import csv
import json
import os
import random
import signal
from datetime import datetime, timedelta, timezone
from pathlib import Path

from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub.exceptions import AuthenticationError, EventHubError
from dotenv import load_dotenv

FOLDER = Path(__file__).resolve().parent
RAW_FILE = FOLDER.parent / "data/raw/consumer_electronics_sales_data.csv"
REPLAY_LOG = FOLDER / "replay_log.jsonl"
FAILED_FILE = FOLDER / "failed_events.jsonl"

SEED = 20521439
ORIGIN = "simulated"
EVENT_TYPES = ["view", "cart", "purchase"]
EVENT_WEIGHTS = [70, 20, 10]  # simulated: most visits are only views
MAX_ATTEMPTS = 4
SEND_TIMEOUT = 30  # seconds
FINISHED = None  # put in the queue to say "no more events"


def load_products():
    """Read the fields we need from the original Kaggle file."""
    with open(RAW_FILE, encoding="utf-8-sig", newline="") as file:
        return [
            {
                "product_id": row["ProductID"].strip(),
                "category": row["ProductCategory"].strip(),
                "satisfaction": int(row["CustomerSatisfaction"]),
            }
            for row in csv.DictReader(file)
        ]


def format_time(moment):
    """2026-12-31T09:30:00.100Z style, which Stream Analytics can read."""
    text = moment.isoformat(timespec="milliseconds")
    return text.replace("+00:00", "Z")


def simulate_events(products, replay_start, rate, total):
    """Yield the seven-field events one at a time, using the fixed seed."""
    rng = random.Random(SEED)
    order = products[:]
    rng.shuffle(order)
    replay_id = replay_start.strftime("%Y%m%dT%H%M%S")
    for number in range(total):
        product = order[number % len(order)]
        # Most pages answer in about 120 ms and a few are much slower
        latency = round(rng.lognormvariate(4.8, 0.5))
        moment = replay_start + timedelta(seconds=number / rate)
        yield {
            "event_id": f"{replay_id}-{number + 1:06d}",
            "product_id": product["product_id"],
            "category": product["category"],
            "event_type": rng.choices(EVENT_TYPES, EVENT_WEIGHTS)[0],
            "metric_value": (product["satisfaction"] - 3) / 2,
            "latency_ms": min(max(latency, 20), 3000),
            "event_timestamp": format_time(moment),
        }


def save_failed(events):
    """Keep events that could not be sent, so none are lost silently."""
    with open(FAILED_FILE, "a", encoding="utf-8") as file:
        for event in events:
            file.write(json.dumps(event) + "\n")


def to_event_data(event):
    """Turn one event into JSON, with its origin attached as a label."""
    data = EventData(json.dumps(event))
    data.content_type = "application/json"
    data.properties = {"origin": ORIGIN, "seed": SEED}
    return data


async def send_with_retry(client, events):
    """Send one batch. Return True if sent, False if every attempt failed."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            batch = [to_event_data(event) for event in events]
            await asyncio.wait_for(client.send_batch(batch), SEND_TIMEOUT)
            return True
        except AuthenticationError:
            raise  # a wrong key never fixes itself, so do not retry
        except (EventHubError, OSError, asyncio.TimeoutError) as error:
            print(f"Send failed, attempt {attempt} of {MAX_ATTEMPTS}: "
                  f"{type(error).__name__}")
            if attempt < MAX_ATTEMPTS:
                await asyncio.sleep(2 ** (attempt - 1))  # 1, 2, 4 seconds
    return False


async def make_events(queue, events, rate, stop):
    """Put events in the queue at the chosen speed until told to stop."""
    clock = asyncio.get_running_loop()
    start = clock.time()
    for number, event in enumerate(events):
        delay = start + number / rate - clock.time()
        try:
            await asyncio.wait_for(stop.wait(), timeout=max(delay, 0))
        except asyncio.TimeoutError:
            pass  # normal: it is time for the next event
        if stop.is_set():
            break
        await queue.put(event)
    await queue.put(FINISHED)


async def send_events(queue, client, stop, counts):
    """Send everything waiting in the queue as one batch, then repeat."""
    finished = False
    next_report = 0
    while not finished:
        waiting = [await queue.get()]
        while not queue.empty():
            waiting.append(queue.get_nowait())
        if FINISHED in waiting:
            finished = True
            waiting.remove(FINISHED)
        if not waiting:
            continue

        try:
            sent = (not counts["key_rejected"]
                    and await send_with_retry(client, waiting))
        except AuthenticationError:
            print("Azure rejected the key. Check EVENTHUB_CONNECTION_STRING.")
            counts["key_rejected"] = True
            stop.set()
            sent = False

        if sent:
            counts["sent"] += len(waiting)
            if counts["sent"] >= next_report:
                print(f"Sent {counts['sent']:>5} events | "
                      f"latest: {json.dumps(waiting[-1])}")
                next_report = counts["sent"] + 50
        else:
            counts["failed"] += len(waiting)
            save_failed(waiting)


async def run_replay(client, events, rate, stop):
    """Run the maker and the sender together and return the counts."""
    counts = {"sent": 0, "failed": 0, "key_rejected": False}
    queue = asyncio.Queue(maxsize=1000)  # the maker waits if this fills up
    await asyncio.gather(
        make_events(queue, events, rate, stop),
        send_events(queue, client, stop, counts),
    )
    return counts


def connect():
    """Open the Event Hubs client with the send-only key from .env."""
    load_dotenv(FOLDER.parent / ".env")
    connection = os.getenv("EVENTHUB_CONNECTION_STRING", "")
    if not connection.startswith("Endpoint="):
        raise SystemExit("EVENTHUB_CONNECTION_STRING is missing from .env")
    return EventHubProducerClient.from_connection_string(
        connection,
        eventhub_name=os.getenv("EVENTHUB_NAME", "shopping-events"),
        retry_total=0,  # send_with_retry does the retrying
    )


async def main(options):
    total = round(options.rate * options.minutes * 60)
    products = load_products()

    if options.dry_run:
        start = datetime.now(timezone.utc)
        print(f"DRY RUN: nothing is sent. Origin of events: {ORIGIN}")
        for event in simulate_events(products, start, options.rate, 5):
            print(json.dumps(event))
        return

    # Ctrl+C sets "stop" instead of ending the program in the middle
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    signal.signal(signal.SIGINT,
                  lambda *_: loop.call_soon_threadsafe(stop.set))

    client = connect()
    replay_start = datetime.now(timezone.utc)
    print("=== SIMULATED SHOPPING EVENTS TO EVENT HUBS ===")
    print(f"Origin: {ORIGIN}, seed {SEED}")
    print(f"Replay start (UTC): {format_time(replay_start)}")
    print(f"Speed: {options.rate} events a second, {total} events planned")
    print("Press Ctrl+C once to stop safely\n")

    events = simulate_events(products, replay_start, options.rate, total)
    async with client:  # always closes the connection at the end
        counts = await run_replay(client, events, options.rate, stop)

    seconds = (datetime.now(timezone.utc) - replay_start).total_seconds()
    record = {
        "replay_start_utc": format_time(replay_start),
        "origin": ORIGIN,
        "seed": SEED,
        "timestamp_rule": "replay_start_utc + event number / rate",
        "rate_per_second": options.rate,
        "planned": total,
        "sent": counts["sent"],
        "failed": counts["failed"],
        "stopped_early": stop.is_set(),
    }
    with open(REPLAY_LOG, "a", encoding="utf-8") as file:
        file.write(json.dumps(record) + "\n")

    print("\n=== REPLAY SUMMARY ===")
    print(f"Sent: {counts['sent']}")
    print(f"Failed (saved to {FAILED_FILE.name}): {counts['failed']}")
    print(f"Stopped early: {stop.is_set()}")
    print(f"Time taken: {seconds:.1f} s")
    print(f"Average speed: {counts['sent'] / seconds:.1f} events a second")
    print("Connection closed. Replay recorded in", REPLAY_LOG.name)


def read_options():
    parser = argparse.ArgumentParser(description="Send simulated events.")
    parser.add_argument("--rate", type=int, default=10,
                        choices=range(5, 21), metavar="5-20",
                        help="events a second (default 10)")
    parser.add_argument("--minutes", type=float, default=5,
                        help="how long to run (default 5)")
    parser.add_argument("--dry-run", action="store_true",
                        help="print five events and send nothing")
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(main(read_options()))
