"""Shared Spark setup used by every Phase 1 script.

Starts Spark on this laptop, adds Delta Lake, and connects to ADLS Gen2.
The storage key is read from .env, so it never appears in the code.
"""
import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from dotenv import load_dotenv
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Same version as the Hadoop files inside PySpark 3.5.7
HADOOP_AZURE = "org.apache.hadoop:hadoop-azure:3.3.4"


def get_setting(name):
    """Read a setting from .env and stop with a clear message if missing."""
    value = os.getenv(name)
    if not value or value == "PASTE_KEY_HERE":
        raise SystemExit(f"{name} is missing. Add it to the .env file.")
    return value


def lake_path(container, folder=""):
    """Build the full ADLS Gen2 address of a folder in a container."""
    account = get_setting("AZURE_STORAGE_ACCOUNT")
    return f"abfss://{container}@{account}.dfs.core.windows.net/{folder}"


def get_spark(app_name):
    """Start Spark with Delta Lake and access to the storage account."""
    account = get_setting("AZURE_STORAGE_ACCOUNT")
    key = get_setting("AZURE_STORAGE_KEY")

    if os.name == "nt":  # these helper files are only needed on Windows
        os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
        hadoop_bin = os.path.join(os.environ["HADOOP_HOME"], "bin")
        os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ["PATH"]
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"  # this computer only

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # Small dataset, so use few pieces (defaults are 200 and 50)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )
    spark = configure_spark_with_delta_pip(
        builder, extra_packages=[HADOOP_AZURE]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    # Put the key in the Hadoop settings, not spark.conf: the Spark UI
    # lists spark.conf values on its SQL pages
    spark.sparkContext._jsc.hadoopConfiguration().set(
        f"fs.azure.account.key.{account}.dfs.core.windows.net", key
    )
    return spark


def stop_spark(spark):
    """Stop Spark and hide the harmless Windows clean-up message."""
    spark.sparkContext.setLogLevel("OFF")
    spark.stop()
