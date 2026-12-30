import os
import sys
import tempfile

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# 1. Tell Spark where the Windows helper files and Python are
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]
os.environ["PYSPARK_PYTHON"] = sys.executable

# 2. Describe the Spark session we want
builder = (
    SparkSession.builder.appName("spark-test")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

# 3. Add Delta Lake and start Spark
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# 4. Save five rows as a Delta table, then read them back
test_path = os.path.join(tempfile.gettempdir(), "bda_delta_test")
spark.range(5).write.format("delta").mode("overwrite").save(test_path)
rows = spark.read.format("delta").load(test_path)

print("Spark version:", spark.version)
print("Rows read back from Delta:", rows.count())

# 5. Hide the harmless Windows clean-up message, then stop Spark
spark.sparkContext.setLogLevel("OFF")
spark.stop()
