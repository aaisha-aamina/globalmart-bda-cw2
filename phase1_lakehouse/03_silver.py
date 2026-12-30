"""Task 1.1 Silver: clean, typed and standardised records.

1. Convert the Bronze text columns to proper types.
2. Reject rows whose product ID is empty or not a whole number.
3. Add the standard columns from Table 3 of the brief.
4. Save as a Delta table partitioned by category.

GENERATED DATA: event_timestamp and summary_context are not in the Kaggle
file. They are generated here by fixed rules, and the *_origin columns
say so on every row.
"""
from pyspark.sql import functions as F

from spark_setup import get_spark, lake_path, stop_spark

BRONZE_TABLE = lake_path("bronze", "electronics_sales")
SILVER_TABLE = lake_path("silver", "electronics_sales")
REJECTED_TABLE = lake_path("silver", "electronics_sales_rejected")

# Rules for the simulated event time
SEED = 20521439
FIRST_DAY = "2026-10-01 00:00:00"  # UTC
NUMBER_OF_DAYS = 90

NATIVE_TYPES = {
    "ProductID": "string",
    "ProductCategory": "string",
    "ProductBrand": "string",
    "ProductPrice": "double",
    "CustomerAge": "int",
    "CustomerGender": "int",
    "PurchaseFrequency": "int",
    "CustomerSatisfaction": "int",
    "PurchaseIntent": "int",
}
LINEAGE_COLUMNS = ["source_file", "source_row_number", "source_sha256",
                   "ingest_timestamp"]


def split_by_product_id(rows):
    """Return (accepted, rejected) rows using the product ID rule."""
    product_id = F.trim(F.coalesce("ProductID", F.lit("")))
    checked = rows.withColumn(
        "reject_reason",
        F.when(product_id == "", "empty product_id")
        .when(~product_id.rlike("^[0-9]+$"), "product_id is not a number"),
    )
    accepted = checked.filter("reject_reason IS NULL").drop("reject_reason")
    rejected = checked.filter("reject_reason IS NOT NULL")
    return accepted, rejected


def convert_types(rows):
    """Trim the text columns and convert the number columns."""
    return rows.select(
        *[F.trim(name).cast(new_type).alias(name)
          for name, new_type in NATIVE_TYPES.items()],
        *LINEAGE_COLUMNS,
    )


def add_standard_columns(rows):
    """Add the Table 3 columns, keeping every native column."""
    file_stem = F.regexp_replace("source_file", r"\.csv$", "")
    row_number = F.lpad(F.col("source_row_number").cast("string"), 6, "0")
    rows = rows.withColumn("record_id",
                           F.concat_ws("-", file_stem, row_number))

    # The same record_id and seed always give the same simulated time
    seconds_in_period = NUMBER_OF_DAYS * 24 * 60 * 60
    offset = F.pmod(F.xxhash64("record_id", F.lit(SEED)),
                    F.lit(seconds_in_period))
    first_second = F.unix_timestamp(F.lit(FIRST_DAY))

    return (
        rows
        .withColumn("product_id", F.col("ProductID"))
        .withColumn("category", F.col("ProductCategory"))
        .withColumn("primary_metric", F.col("ProductPrice"))
        .withColumn("secondary_metric",
                    F.col("CustomerSatisfaction").cast("double"))
        .withColumn("target_label", F.col("PurchaseIntent"))
        .withColumn("event_timestamp",
                    F.timestamp_seconds(first_second + offset))
        .withColumn("summary_context", F.format_string(
            "Product record: brand %s, category %s, price %.2f in published "
            "currency units, customer satisfaction %d out of 5.",
            "ProductBrand", "ProductCategory", "ProductPrice",
            "CustomerSatisfaction"))
        .withColumn("scd_value", F.col("ProductPrice"))
        .withColumn("event_timestamp_origin",
                    F.lit(f"simulated, seed {SEED}"))
        .withColumn("summary_context_origin",
                    F.lit("generated from native fields"))
    )


def check_quality(rows):
    """Count problems. Every count should be zero."""
    required = [*NATIVE_TYPES, "record_id", "event_timestamp",
                "summary_context"]
    any_missing = " OR ".join(f"{name} IS NULL" for name in required)
    rules = {
        "missing or unconvertible values": any_missing,
        "price not above zero": "NOT primary_metric > 0",
        "satisfaction outside 1 to 5": "NOT secondary_metric BETWEEN 1 AND 5",
        "label not 0 or 1": "target_label NOT IN (0, 1)",
    }
    counts = rows.select(
        *[F.count_if(F.expr(rule)).alias(name)
          for name, rule in rules.items()],
        (F.count("*") - F.countDistinct("record_id"))
        .alias("repeated record_id"),
        (F.count("*") - F.countDistinct("product_id"))
        .alias("repeated product_id"),
    )
    return counts.first().asDict()


def demonstrate_reject_rule(spark):
    """Try the product ID rule on four made-up rows (never saved)."""
    made_up = spark.createDataFrame(
        [("5874",), ("",), (None,), ("abc",)], "ProductID STRING")
    accepted, rejected = split_by_product_id(made_up)
    return accepted.count(), rejected.count()


def main():
    spark = get_spark("phase1-silver")
    try:
        bronze = spark.read.format("delta").load(BRONZE_TABLE)
        accepted, rejected = split_by_product_id(bronze)
        silver = add_standard_columns(convert_types(accepted)).cache()

        problems = check_quality(silver)
        # A repeated product is allowed; the other problems are not
        repeated_products = problems.pop("repeated product_id")
        if any(problems.values()):
            raise ValueError(f"Silver not saved. Problems: {problems}")

        (silver.repartition("category").write.format("delta")
         .mode("overwrite").option("overwriteSchema", True)
         .partitionBy("category").save(SILVER_TABLE))
        (rejected.write.format("delta").mode("overwrite")
         .option("overwriteSchema", True).save(REJECTED_TABLE))

        saved = spark.read.format("delta").load(SILVER_TABLE)
        saved_rejects = spark.read.format("delta").load(REJECTED_TABLE)
        kept, refused = demonstrate_reject_rule(spark)

        print("\n=== SILVER RESULTS ===")
        print("Delta table:", SILVER_TABLE)
        print("Rows in Bronze:  ", bronze.count())
        print("Rows in Silver:  ", saved.count())
        print("Rows rejected:   ", saved_rejects.count())
        for name, count in problems.items():
            print(f"Check - {name}: {count}")
        print("Repeated product_id:", repeated_products)
        print(f"Reject rule tried on 4 made-up rows: {kept} kept, "
              f"{refused} rejected")
        print("\nRows in each category partition:")
        saved.groupBy("category").count().orderBy("category").show()
        print("Standard columns (event_timestamp is simulated):")
        first_rows = saved.orderBy("record_id").limit(3)
        first_rows.select(
            "record_id", "product_id", "category", "primary_metric",
            "secondary_metric", "target_label", "scd_value",
            "event_timestamp",
        ).show(vertical=True, truncate=False)
        first_rows.select("summary_context").show(truncate=False)
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
