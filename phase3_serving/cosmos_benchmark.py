"""Task 3.1: compare the Request Units (RU) of three ways to read Cosmos DB.

(a) Point read: one document, found by its id and partition key.
(b) Projected single-partition query: three fields from one partition.
(c) Cross-partition query: every product with a low satisfaction score.

The RU figures come from Cosmos DB itself, through its Python library.
Run cosmos_load.py first.
"""
import json
import statistics
import time
from pathlib import Path

from cosmos_setup import get_container, request_charge

RUNS = 5
PRODUCT_ID = "11422"  # the first product chosen by cosmos_load.py
LOW_SATISFACTION = 2  # satisfaction score, from 1 to 5
RESULTS_FILE = Path(__file__).with_name("ru_benchmark.json")

# Projection: ask for three fields instead of the whole document
ONE_PRODUCT_SQL = ("SELECT c.product_id, c.category, c.secondary_metric "
                   "FROM c WHERE c.product_id = @value")
LOW_SCORE_SQL = ("SELECT c.product_id, c.category, c.secondary_metric "
                 "FROM c WHERE c.secondary_metric <= @value")


def point_read(container):
    """(a) Go straight to one document. Return (documents, RU)."""
    document = container.read_item(PRODUCT_ID, partition_key=PRODUCT_ID)
    return [document], request_charge(document.get_response_headers())


def run_query(container, sql, value, **where):
    """Run a query and add up the RU of every page of results."""
    charges = []
    documents = list(container.query_items(
        sql,
        parameters=[{"name": "@value", "value": value}],
        response_hook=lambda headers, _: charges.append(
            request_charge(headers)),
        **where,
    ))
    return documents, sum(charges)


def single_partition_query(container):
    """(b) The partition key tells Cosmos DB where to look."""
    return run_query(container, ONE_PRODUCT_SQL, PRODUCT_ID,
                     partition_key=PRODUCT_ID)


def cross_partition_query(container):
    """(c) No partition key is given, so every partition is searched."""
    return run_query(container, LOW_SCORE_SQL, LOW_SATISFACTION,
                     enable_cross_partition_query=True)


OPERATIONS = {
    "(a) Point read": point_read,
    "(b) Single-partition query": single_partition_query,
    "(c) Cross-partition query": cross_partition_query,
}


def measure(container, operation, runs=RUNS):
    """Repeat one operation and return its results."""
    operation(container)  # one unmeasured run, so connections are ready
    charges, times = [], []
    for _ in range(runs):
        started = time.perf_counter()
        documents, charge = operation(container)
        times.append((time.perf_counter() - started) * 1000)
        charges.append(round(charge, 2))
    median = statistics.median(charges)
    return {
        "documents": len(documents),
        "ru_each_run": charges,
        "ru_median": median,
        "ru_per_document": round(median / max(len(documents), 1), 3),
        "median_ms": round(statistics.median(times), 1),
    }


def main():
    container = get_container()
    results = {name: measure(container, operation)
               for name, operation in OPERATIONS.items()}
    partitions = len(list(container.read_feed_ranges()))

    print("\n=== COSMOS DB REQUEST UNIT BENCHMARK ===")
    print(f"Product: {PRODUCT_ID} | Low satisfaction: {LOW_SATISFACTION}"
          f" or below | Runs: {RUNS}, medians shown")
    print(f"\n{'Operation':<28}{'Documents':>10}{'RU':>8}"
          f"{'RU/document':>13}{'Time (ms)':>11}")
    for name, row in results.items():
        print(f"{name:<28}{row['documents']:>10}{row['ru_median']:>8.2f}"
              f"{row['ru_per_document']:>13.3f}{row['median_ms']:>11.1f}")
    print("\nRU in each run:")
    for name, row in results.items():
        print(f"  {name:<28}{row['ru_each_run']}")
    print(f"\nPhysical partitions in the container: {partitions}")
    print("Time includes the internet journey from this laptop to Azure.")

    RESULTS_FILE.write_text(json.dumps(
        {"measured_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
         "product_id": PRODUCT_ID, "low_satisfaction": LOW_SATISFACTION,
         "physical_partitions": partitions, "results": results},
        indent=2) + "\n", encoding="utf-8")
    print("Saved to", RESULTS_FILE.name)


if __name__ == "__main__":
    main()
