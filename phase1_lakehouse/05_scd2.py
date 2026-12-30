"""Task 1.2: keep a price history with SCD Type 2 and one Delta MERGE.

Dim_ProductState holds one row per product per price:
- is_current = True  and valid_to = NULL  -> the price now
- is_current = False and valid_to is set  -> an old price

SYNTHETIC DATA: the Kaggle file has no price changes. This script makes a
batch of 500 products by fixed rules. Bronze and Silver are not changed.

Business key: product_id. If a product appeared more than once, the row
with the latest event_timestamp (then record_id) would be used.
"""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_setup import get_spark, lake_path, stop_spark

SILVER_TABLE = lake_path("silver", "electronics_sales")
CHANGES_TABLE = lake_path("silver", "synthetic_price_changes")
DIM_TABLE = lake_path("gold", "dim_product_state")

SEED = 20521439
BATCH_SIZE = 500
CHANGE_TIME = "2026-12-30 00:00:00"  # UTC, after every simulated event
DIM_COLUMNS = ["product_id", "scd_value", "is_current", "valid_from",
               "valid_to", "value_origin"]


def first_version(silver):
    """Build the starting table: one current row for each product."""
    latest_first = Window.partitionBy("product_id").orderBy(
        F.desc("event_timestamp"), F.desc("record_id"))
    return (
        silver.withColumn("position", F.row_number().over(latest_first))
        .filter("position = 1")
        .select(
            "product_id", "scd_value",
            F.lit(True).alias("is_current"),
            F.col("event_timestamp").alias("valid_from"),
            F.lit(None).cast("timestamp").alias("valid_to"),
            F.lit("Kaggle price, simulated date").alias("value_origin"),
        )
    )


def make_price_changes(products):
    """Choose 500 products and give them new prices by fixed rules.

    Every 10th price stays the same, to test the change detection.
    The others move by 1% to 10%, up or down.
    """
    random_order = F.xxhash64("product_id", F.lit(SEED))
    chosen = (products.withColumn("random_order", random_order)
              .orderBy("random_order", "product_id").limit(BATCH_SIZE))
    sequence = F.row_number().over(
        Window.orderBy("random_order", "product_id"))

    size = F.pmod(F.xxhash64("product_id", F.lit(SEED + 1)), F.lit(10)) + 1
    goes_up = F.pmod(F.xxhash64("product_id", F.lit(SEED + 2)), F.lit(2)) == 1
    percent = F.when(F.col("change_sequence") % 10 == 0, 0).when(
        goes_up, size).otherwise(-size)
    new_price = F.round(F.col("scd_value") * (1 + F.col("percent") / 100), 2)

    return (
        chosen.withColumn("change_sequence", sequence)
        .withColumn("percent", percent)
        .select(
            "change_sequence", "product_id", "percent",
            F.when(F.col("percent") == 0, F.col("scd_value"))
            .otherwise(new_price).alias("scd_value"),
            F.lit(CHANGE_TIME).cast("timestamp").alias("effective_from"),
            F.lit(f"synthetic, seed {SEED}").alias("value_origin"),
        )
    )


def apply_changes(spark, changes):
    """Close old prices and insert new ones in a single MERGE."""
    if changes.count() != changes.select("product_id").distinct().count():
        raise ValueError("A product appears twice in the change batch.")

    dim = DeltaTable.forPath(spark, DIM_TABLE)
    current = dim.toDF().filter("is_current").select(
        "product_id", F.col("scd_value").alias("old_value"),
        F.col("valid_from").alias("old_from"))

    # A changed price needs two actions, so it appears twice in the source:
    # 1. With its product_id as merge_key: matches and closes the old row
    to_close = changes.withColumn("merge_key", F.col("product_id"))
    # 2. With an empty merge_key: matches nothing, so a new row is inserted
    to_insert = (
        changes.join(current, "product_id")
        .filter("scd_value <> old_value AND effective_from > old_from")
        .drop("old_value", "old_from")
        .withColumn("merge_key", F.lit(None).cast("string"))
    )

    (
        dim.alias("old")
        .merge(to_close.unionByName(to_insert).alias("new"),
               "old.product_id = new.merge_key AND old.is_current = true")
        .whenMatchedUpdate(
            condition="new.scd_value <> old.scd_value "
                      "AND new.effective_from > old.valid_from",
            set={"is_current": "false", "valid_to": "new.effective_from"})
        .whenNotMatchedInsert(values={
            "product_id": "new.product_id",
            "scd_value": "new.scd_value",
            "is_current": "true",
            "valid_from": "new.effective_from",
            "valid_to": "NULL",
            "value_origin": "new.value_origin"})
        .execute()
    )
    metrics = dim.history(1).select("operationMetrics").first()[0]
    return (int(metrics["numTargetRowsUpdated"]),
            int(metrics["numTargetRowsInserted"]))


def check_history(dim):
    """Count broken history rules. Every count should be zero."""
    per_product = dim.groupBy("product_id").agg(
        F.count_if("is_current").alias("current_rows"))
    by_time = Window.partitionBy("product_id").orderBy("valid_from")
    rows = dim.withColumn("next_from", F.lead("valid_from").over(by_time))
    return {
        "products without exactly one current row":
            per_product.filter("current_rows <> 1").count(),
        "current rows with an end date":
            dim.filter("is_current AND valid_to IS NOT NULL").count(),
        "old rows without an end date":
            dim.filter("NOT is_current AND valid_to IS NULL").count(),
        "gaps or overlaps between versions":
            rows.filter("NOT valid_to <=> next_from").count(),
    }


def show_products(dim, product_ids):
    """Print the history of a few example products."""
    (dim.filter(F.col("product_id").isin(product_ids))
     .orderBy("product_id", "valid_from").select(*DIM_COLUMNS)
     .show(truncate=False))


def main():
    spark = get_spark("phase1-scd2")
    try:
        silver = spark.read.format("delta").load(SILVER_TABLE)
        (first_version(silver).coalesce(1).write.format("delta")
         .mode("overwrite").option("overwriteSchema", True).save(DIM_TABLE))
        before = spark.read.format("delta").load(DIM_TABLE).cache()
        rows_before = before.count()

        (make_price_changes(before).coalesce(1).write.format("delta")
         .mode("overwrite").option("overwriteSchema", True)
         .save(CHANGES_TABLE))
        changes = spark.read.format("delta").load(CHANGES_TABLE).cache()

        # Two products whose price changes and one whose price does not
        examples = [row.product_id for row in changes.filter(
            "change_sequence IN (1, 2, 10)").collect()]

        print("\n=== SCD TYPE 2 RESULTS ===")
        print("Table:", DIM_TABLE)
        print("Products in the change batch:", changes.count())
        print("  with a new price:", changes.filter("percent <> 0").count())
        print("  with the same price:", changes.filter("percent = 0").count())
        print("\nBEFORE the MERGE:")
        show_products(before, examples)

        closed, inserted = apply_changes(spark, changes)
        after = spark.read.format("delta").load(DIM_TABLE)
        print("AFTER the MERGE:")
        show_products(after, examples)
        print("Rows before:", rows_before)
        print("Old rows closed:", closed)
        print("New rows inserted:", inserted)
        print("Rows after:", after.count())

        again = apply_changes(spark, changes)
        print(f"Same batch applied again: {again[0]} closed, "
              f"{again[1]} inserted")

        problems = check_history(spark.read.format("delta").load(DIM_TABLE))
        for name, count in problems.items():
            print(f"Check - {name}: {count}")
        if any(problems.values()) or any(again):
            raise ValueError("The price history is not correct.")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
