"""Check that Spark can write to and read from ADLS Gen2.

Saves five made-up rows in the bronze container, reads them back, then
deletes them. It does not use the coursework data.
"""
from spark_setup import get_spark, lake_path, stop_spark

spark = get_spark("adls-connection-test")
test_path = lake_path("bronze", "_connection_test")

try:
    spark.range(5).write.format("delta").mode("overwrite").save(test_path)
    rows = spark.read.format("delta").load(test_path).count()
    print("Connected to:", test_path)
    print("Rows written to Azure and read back:", rows)
finally:
    # Remove the test folder, even if a step above failed
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(test_path)
    file_system = path.getFileSystem(spark._jsparkSession.sessionState()
                                     .newHadoopConf())
    print("Test folder deleted:", file_system.delete(path, True))
    stop_spark(spark)
