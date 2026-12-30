"""Task 1.1 Bronze: ingest the original Kaggle CSV without changing it.

1. Copy the CSV to the bronze container and check it is an exact copy.
2. Read that copy with every column as text, so no value is altered.
3. Add columns that record when and where each row came from.
4. Save as a Delta table, then compare every value with the original.
"""
import csv
import hashlib

from pyspark.sql import functions as F

from spark_setup import PROJECT_ROOT, get_spark, lake_path, stop_spark

FILE_NAME = "consumer_electronics_sales_data.csv"
LOCAL_CSV = PROJECT_ROOT / "data" / "raw" / FILE_NAME
RAW_COPY = lake_path("bronze", f"raw/{FILE_NAME}")
BRONZE_TABLE = lake_path("bronze", "electronics_sales")

SOURCE_URL = ("https://www.kaggle.com/datasets/rabieelkharoua/"
              "consumer-electronics-sales-dataset")
SOURCE_PUBLISHER = "rabieelkharoua (Kaggle)"
SOURCE_LICENCE = "CC BY 4.0"

NATIVE_COLUMNS = [
    "ProductID", "ProductCategory", "ProductBrand", "ProductPrice",
    "CustomerAge", "CustomerGender", "PurchaseFrequency",
    "CustomerSatisfaction", "PurchaseIntent",
]


def copy_csv_to_lake(spark):
    """Upload the CSV and return its SHA-256 fingerprint."""
    jvm = spark.sparkContext._jvm
    target = jvm.org.apache.hadoop.fs.Path(RAW_COPY)
    source = jvm.org.apache.hadoop.fs.Path(LOCAL_CSV.as_uri())
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    # False = keep the local file, True = replace an earlier upload
    target.getFileSystem(hadoop_conf).copyFromLocalFile(
        False, True, source, target)

    local_hash = hashlib.sha256(LOCAL_CSV.read_bytes()).hexdigest()
    lake_hash = (spark.read.format("binaryFile").load(RAW_COPY)
                 .select(F.sha2("content", 256)).first()[0])
    if local_hash != lake_hash:
        raise ValueError("The copy in Azure does not match the original.")
    return local_hash


def read_raw(spark):
    """Read the CSV as text and stop if the header is not as expected."""
    schema = ", ".join(f"{name} STRING" for name in NATIVE_COLUMNS)
    return (
        spark.read.schema(schema)
        .option("header", True)
        .option("enforceSchema", False)  # compare the header with schema
        .option("mode", "FAILFAST")      # stop on any badly formed row
        .csv(RAW_COPY)
    )


def add_provenance(raw, file_hash):
    """Add the ingestion and source columns next to the native ones."""
    # Row numbers follow the file order only if one task reads the file
    if raw.rdd.getNumPartitions() != 1:
        raise ValueError("Expected the CSV to be read in one piece.")
    return raw.select(
        *NATIVE_COLUMNS,
        (F.monotonically_increasing_id() + 1).alias("source_row_number"),
        F.current_timestamp().alias("ingest_timestamp"),
        F.col("_metadata.file_name").alias("source_file"),
        F.lit(file_hash).alias("source_sha256"),
        F.lit(SOURCE_URL).alias("source_url"),
        F.lit(SOURCE_PUBLISHER).alias("source_publisher"),
        F.lit(SOURCE_LICENCE).alias("source_licence"),
    )


def count_differences(bronze):
    """Compare Bronze with the original CSV and count changed values."""
    with open(LOCAL_CSV, encoding="utf-8", newline="") as file:
        original = list(csv.reader(file))[1:]  # skip the header
    saved = (bronze.orderBy("source_row_number")
             .select(*NATIVE_COLUMNS).collect())
    if len(original) != len(saved):
        raise ValueError(f"CSV has {len(original)} rows, "
                         f"Bronze has {len(saved)}.")
    changed = sum(
        old != new
        for old_row, new_row in zip(original, saved)
        for old, new in zip(old_row, new_row)
    )
    return len(original), changed


def main():
    spark = get_spark("phase1-bronze")
    try:
        file_hash = copy_csv_to_lake(spark)
        bronze = add_provenance(read_raw(spark), file_hash)
        (bronze.write.format("delta").mode("overwrite")
         .option("overwriteSchema", True).save(BRONZE_TABLE))

        saved = spark.read.format("delta").load(BRONZE_TABLE)
        csv_rows, changed = count_differences(saved)

        print("\n=== BRONZE RESULTS ===")
        print("Exact copy of CSV in Azure:", RAW_COPY)
        print("SHA-256:", file_hash)
        print("Delta table:", BRONZE_TABLE)
        print("Rows in original CSV:", csv_rows)
        print("Rows in Bronze:", saved.count())
        print("Values changed:", changed)
        saved.printSchema()
        saved.orderBy("source_row_number").select(
            "ProductID", "ProductCategory", "ProductPrice",
            "source_row_number", "ingest_timestamp", "source_file",
        ).show(5, truncate=36)

        if changed:
            raise ValueError("Bronze does not match the original CSV.")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
