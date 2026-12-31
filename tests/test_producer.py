"""Tests for the event producer. They use a fake client, never Azure.

Run:  python -m unittest discover tests -v
"""
import asyncio
import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

from azure.eventhub.exceptions import AuthenticationError, ConnectError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent
                       / "phase2_streaming"))
import producer  # noqa: E402

START = datetime(2026, 12, 31, 9, 0, tzinfo=timezone.utc)
FIELDS = {"event_id", "product_id", "category", "event_type",
          "metric_value", "latency_ms", "event_timestamp"}


class FakeClient:
    """Pretends to be Event Hubs and can fail in a planned way."""

    def __init__(self, errors=()):
        self.errors = list(errors)
        self.received = []

    async def send_batch(self, batch):
        if self.errors:
            raise self.errors.pop(0)
        self.received += [json.loads(data.body_as_str()) for data in batch]


class EventTests(unittest.TestCase):
    def setUp(self):
        self.products = producer.load_products()
        self.events = list(
            producer.simulate_events(self.products, START, 10, 9000))

    def test_every_event_follows_the_contract(self):
        for event in self.events:
            self.assertEqual(set(event), FIELDS)
            self.assertIn(event["event_type"], producer.EVENT_TYPES)
            self.assertIn(event["metric_value"], [-1, -0.5, 0, 0.5, 1])
            self.assertTrue(20 <= event["latency_ms"] <= 3000)

    def test_event_ids_are_unique(self):
        self.assertEqual(len({e["event_id"] for e in self.events}), 9000)

    def test_metric_comes_from_the_kaggle_satisfaction(self):
        real = {p["product_id"]: p for p in self.products}
        for event in self.events:
            product = real[event["product_id"]]
            self.assertEqual(event["category"], product["category"])
            self.assertEqual(event["metric_value"],
                             (product["satisfaction"] - 3) / 2)

    def test_same_seed_gives_same_events(self):
        again = producer.simulate_events(self.products, START, 10, 9000)
        self.assertEqual(self.events, list(again))

    def test_times_follow_the_replay_rule(self):
        self.assertEqual(self.events[0]["event_timestamp"],
                         "2026-12-31T09:00:00.000Z")
        self.assertEqual(self.events[25]["event_timestamp"],
                         "2026-12-31T09:00:02.500Z")


class SendingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.failed_file = Path(folder.name) / "failed.jsonl"
        self.events = list(producer.simulate_events(
            producer.load_products(), START, 200, 40))
        file_patch = patch.object(producer, "FAILED_FILE", self.failed_file)
        file_patch.start()
        self.addCleanup(file_patch.stop)
        self.stop = asyncio.Event()

    async def replay(self, client):
        # The rate of 200 only makes the tests quick
        return await producer.run_replay(client, self.events, 200, self.stop)

    def saved_as_failed(self):
        return [json.loads(line) for line
                in self.failed_file.read_text(encoding="utf-8").splitlines()]

    async def test_all_events_arrive_once_and_in_order(self):
        client = FakeClient()
        counts = await self.replay(client)
        self.assertEqual(client.received, self.events)
        self.assertEqual((counts["sent"], counts["failed"]), (40, 0))

    async def test_short_problem_is_retried(self):
        client = FakeClient([ConnectError("test"), ConnectError("test")])
        with patch.object(producer.asyncio, "sleep", AsyncMock()):
            sent = await producer.send_with_retry(client, self.events)
        self.assertTrue(sent)
        self.assertEqual(client.received, self.events)

    async def test_events_are_saved_when_every_attempt_fails(self):
        client = FakeClient([ConnectError("test")] * producer.MAX_ATTEMPTS)
        with patch.object(producer.asyncio, "sleep", AsyncMock()):
            counts = await self.replay(client)
        failed = self.saved_as_failed()
        self.assertGreater(len(failed), 0)
        self.assertEqual(counts["failed"], len(failed))
        self.assertEqual(failed + client.received, self.events)

    async def test_wrong_key_stops_the_replay(self):
        client = FakeClient([AuthenticationError("test")])
        counts = await self.replay(client)
        self.assertTrue(counts["key_rejected"] and self.stop.is_set())
        self.assertEqual(counts["sent"], 0)
        self.assertEqual(counts["failed"], len(self.saved_as_failed()))

    async def test_stop_sends_what_is_waiting_then_ends(self):
        client = FakeClient()
        asyncio.get_running_loop().call_later(0.05, self.stop.set)
        counts = await self.replay(client)
        self.assertTrue(0 < counts["sent"] < 40)
        self.assertEqual(client.received, self.events[:counts["sent"]])


if __name__ == "__main__":
    unittest.main()
