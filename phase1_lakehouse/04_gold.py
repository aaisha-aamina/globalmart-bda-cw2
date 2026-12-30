"""Task 1.1 Gold: product and category summaries for the business.

Units and meaning for the ODD track (electronics):
- record_count: number of source records.
- avg_primary_metric: average price, in the currency units published by
  Kaggle (the currency is not named). Shows the price level.
- avg_secondary_metric: average customer satisfaction, 1 (low) to 5 (high).
- positive_target_rate: share of records with PurchaseIntent = 1, from
  0 to 1. Shows how often customers intended to buy.

For the EVEN track (warehouse) the same columns would mean average stock
in units, average fulfilment time in seconds, and the share of records
at risk. There a high positive rate is bad news; here it is good news.
"""
from pyspark.sql import functions as F

from spark_setup import get_spark, lake_path, stop_spark

SILVER_TABLE = lake_path("silver", "electronics_sales")
PRODUCT_TABLE = lake_path("gold", "product_summary")
CATEGORY_TABLE = lake_path("gold", "category_summary")

UNITS = {
    "record_count": "number of source records",
    "avg_primary_metric": "average price, published currency units",
    "avg_secondary_metric": "average customer satisfaction, scale 1 to 5",
    "positive_target_rate": "share with PurchaseIntent = 1, from 0 to 1",
}


def summarise(silver, *group_columns):
    """Group Silver and calculate the four Gold measures."""
    summary = silver.groupBy(*group_columns).agg(
        F.count("*").alias("record_count"),
        F.avg("primary_metric").alias("avg_primary_metric"),
        F.avg("secondary_metric").alias("avg_secondary_metric"),
        F.avg("target_label").alias("positive_target_rate"),
    )
    # Store each unit in the table itself as a column comment
    for name, unit in UNITS.items():
        summary = summary.withMetadata(name, {"comment": unit})
    return summary


def save(table, path):
    """Save a small table as one Delta file."""
    (table.coalesce(1).write.format("delta").mode("overwrite")
     .option("overwriteSchema", True).save(path))


def main():
    spark = get_spark("phase1-gold")
    try:
        silver = spark.read.format("delta").load(SILVER_TABLE).cache()
        save(summarise(silver, "category", "product_id"), PRODUCT_TABLE)
        save(summarise(silver, "category"), CATEGORY_TABLE)

        products = spark.read.format("delta").load(PRODUCT_TABLE)
        categories = spark.read.format("delta").load(CATEGORY_TABLE)

        silver_rows = silver.count()
        product_rows = products.count()
        counted = products.agg(F.sum("record_count")).first()[0]
        most_records = products.agg(F.max("record_count")).first()[0]

        print("\n=== GOLD RESULTS ===")
        print("Product table:", PRODUCT_TABLE)
        print("Category table:", CATEGORY_TABLE)
        print("Rows in Silver:                 ", silver_rows)
        print("Records counted in Gold:        ", counted)
        print("Category and product groups:    ", product_rows)
        print("Most records for one product:   ", most_records)
        print("\nUnits stored in the Gold tables:")
        for field in products.schema.fields:
            if "comment" in field.metadata:
                print(f"  {field.name}: {field.metadata['comment']}")

        print("\nProduct summary (first 5 by product_id):")
        products.orderBy(F.col("product_id").cast("int")).show(5)
        print("Category summary (rounded for display only):")
        categories.orderBy("category").select(
            "category", "record_count",
            F.round("avg_primary_metric", 2).alias("avg_primary_metric"),
            F.round("avg_secondary_metric", 3).alias("avg_secondary_metric"),
            F.round("positive_target_rate", 4).alias("positive_target_rate"),
        ).show()

        if counted != silver_rows:
            raise ValueError("Gold does not account for every Silver row.")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
