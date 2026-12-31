"""Task 3.1: load 1,000 Silver products into Cosmos DB.

1. Read the Silver table from ADLS Gen2.
2. Compare product_id and category as possible partition keys.
3. Choose 1,000 products with a fixed rule, so every run picks the same ones.
4. Upsert them, several at a time, and add up the Request Units (RU).

Upsert means: insert the document, or replace it if the id already exists.
Running the script again therefore creates no duplicates.
"""
import hashlib
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from azure.cosmos.exceptions import CosmosHttpResponseError

from cosmos_setup import get_container, request_charge

sys.path.insert(0, str(Path(__file__).resolve().parent.parent
                       / "phase1_lakehouse"))

SEED = 20521439
MAX_PRODUCTS = 1000  # limit set by the brief
WORKERS = 10  # documents sent at the same time

COLUMNS = ["product_id", "category", "primary_metric", "secondary_metric",
           "target_label", "ProductBrand", "record_id"]


def read_silver():
    """Read the columns we need from the Silver Delta table."""
    from spark_setup import get_spark, lake_path, stop_spark
    spark = get_spark("phase3-cosmos-load")
    try:
        table = spark.read.format("delta").load(
            lake_path("silver", "electronics_sales"))
        return [row.asDict() for row in table.select(COLUMNS).collect()]
    finally:
        stop_spark(spark)


def describe_key(rows, column):
    """Count a key's distinct values (cardinality) and its largest share."""
    counts = Counter(row[column] for row in rows)
    largest = max(counts.values())
    return {"key": f"/{column}", "distinct": len(counts),
            "largest": largest, "largest_share": largest / len(rows)}


def choose_products(rows, limit=MAX_PRODUCTS):
    """Pick products in a fixed, mixed-up order based on the seed."""
    if len({row["product_id"] for row in rows}) != len(rows):
        raise ValueError("A product_id is repeated. Choose a rule first.")

    def position(row):
        text = f"{SEED}:{row['product_id']}"
        return hashlib.sha256(text.encode()).hexdigest()

    return sorted(rows, key=position)[:limit]


def make_document(row):
    """Turn one Silver row into a Cosmos DB document."""
    return {
        "id": row["product_id"],
        "product_id": row["product_id"],
        "category": row["category"],
        "primary_metric": row["primary_metric"],  # price, published units
        "secondary_metric": row["secondary_metric"],  # satisfaction, 1 to 5
        "target_label": row["target_label"],  # PurchaseIntent, 0 or 1
        "product_brand": row["ProductBrand"],
        "record_id": row["record_id"],  # traces back to the Kaggle row
    }


def upsert_all(container, documents):
    """Upsert many documents at once. Return (saved, RU used, failed)."""
    def upsert(document):
        try:
            # The library waits and retries by itself if we send too fast
            answer = container.upsert_item(document)
            return request_charge(answer.get_response_headers()), None
        except CosmosHttpResponseError as error:
            return 0.0, f"{document['id']}: status {error.status_code}"

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        results = list(pool.map(upsert, documents))
    failed = [problem for _, problem in results if problem]
    return len(results) - len(failed), sum(ru for ru, _ in results), failed


def main():
    container = get_container()  # check the connection before Spark starts
    rows = read_silver()
    documents = [make_document(row) for row in choose_products(rows)]

    print("\n=== PARTITION KEY CHECK ===")
    for name, group in (("All Silver products", rows),
                        ("Products to load", documents)):
        print(f"{name}: {len(group):,}")
        for column in ("product_id", "category"):
            key = describe_key(group, column)
            print(f"  {key['key']:<12} {key['distinct']:>5,} different values"
                  f" | largest holds {key['largest']:,}"
                  f" ({key['largest_share']:.2%})")

    started = time.perf_counter()
    saved, used, failed = upsert_all(container, documents)
    seconds = time.perf_counter() - started
    stored = list(container.query_items(
        "SELECT VALUE COUNT(1) FROM c", enable_cross_partition_query=True))[0]

    print("\n=== COSMOS DB BULK UPSERT ===")
    print("Target: database globalmart, container products")
    print(f"Upserted: {saved:,} | Failed: {len(failed)}")
    print(f"Time: {seconds:.1f} s, {WORKERS} at a time")
    print(f"Total charge: {used:,.2f} RU")
    if saved:
        print(f"Average charge: {used / saved:.2f} RU a document")
    print(f"Documents now in the container: {stored:,}")
    print("First document sent:", documents[0])
    if failed:
        raise SystemExit(f"Some documents failed: {failed[:5]}")
    if stored != len(documents):
        raise SystemExit("The container does not hold exactly these products.")


if __name__ == "__main__":
    main()
