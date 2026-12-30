"""Task 1.3: the same count done with an RDD and with a DataFrame.

Question: how many low-satisfaction records (CustomerSatisfaction <= 2)
are there for each category and ProductBrand?

Both methods read the same three columns of the Silver table and use four
shuffle partitions, so only the way Spark runs them is different.

Run normally:             python phase1_lakehouse/06_spark_plans.py
Keep the Spark UI open:   python phase1_lakehouse/06_spark_plans.py --keep-ui
"""
import json
import sys
import time
from operator import add
from statistics import median
from urllib.request import urlopen

from pyspark.sql import functions as F

from spark_setup import PROJECT_ROOT, get_setting, get_spark, lake_path
from spark_setup import stop_spark

SILVER_TABLE = lake_path("silver", "electronics_sales")
PLAN_FILE = PROJECT_ROOT / "phase1_lakehouse" / "06_spark_plans_output.txt"
COLUMNS = ["category", "ProductBrand", "CustomerSatisfaction"]
LOW_SCORE = 2
SHUFFLE_PARTITIONS = 4  # same number as spark.sql.shuffle.partitions
TIMED_RUNS = 3


def count_with_rdd(table):
    """Low-level version: we write each step as a Python function.

    select() makes a new DataFrame each time. Without it, PySpark would
    reuse the first RDD, even after the table is cached in memory.
    """
    return (
        table.select(*COLUMNS).rdd
        .filter(lambda row: row.CustomerSatisfaction <= LOW_SCORE)
        .map(lambda row: ((row.category, row.ProductBrand), 1))
        .reduceByKey(add, SHUFFLE_PARTITIONS)
    )


def count_with_dataframe(table):
    """High-level version: we describe the result, Catalyst plans it."""
    return (
        table.select(*COLUMNS)
        .filter(F.col("CustomerSatisfaction") <= LOW_SCORE)
        .groupBy("category", "ProductBrand")
        .count()
    )


def time_both(table):
    """Return the run times in seconds of each method.

    Each run builds a new query, so Spark cannot reuse old shuffle files.
    The order swaps every time so neither method always goes first.
    """
    methods = [("RDD", count_with_rdd), ("DataFrame", count_with_dataframe)]
    times = {"RDD": [], "DataFrame": []}
    for run in range(TIMED_RUNS):
        for name, method in (methods if run % 2 == 0 else methods[::-1]):
            start = time.perf_counter()
            method(table).collect()
            times[name].append(time.perf_counter() - start)
    return times


def time_almost_empty_rdd(context):
    """Time an RDD job with the same 3 + 4 tasks but only three numbers.

    There is almost no data, so this is the cost of starting Python and
    moving data between Java and Python, not the cost of counting.
    """
    times = []
    for _ in range(TIMED_RUNS):
        start = time.perf_counter()
        (context.parallelize(range(3), 3).map(lambda number: (number, 1))
         .reduceByKey(add, SHUFFLE_PARTITIONS).collect())
        times.append(time.perf_counter() - start)
    return times


def show_time(name, values):
    print(f"  {name:<10} median {median(values):6.2f} s"
          f"   (fastest {min(values):.2f}, slowest {max(values):.2f})")


def show_times(title, times):
    print(f"\n{title}")
    for name, values in times.items():
        show_time(name, values)
    ratio = median(times["RDD"]) / median(times["DataFrame"])
    print(f"  RDD time divided by DataFrame time: {ratio:.1f}")


def show_stages(spark, group):
    """Print the stages that ran for one job group, from the Spark UI."""
    context = spark.sparkContext
    address = (f"{context.uiWebUrl}/api/v1/applications/"
               f"{context.applicationId}")

    def read(page):
        with urlopen(f"{address}/{page}", timeout=30) as reply:
            return json.load(reply)

    time.sleep(2)  # give the UI a moment to record the last job
    jobs = [job for job in read("jobs") if job.get("jobGroup") == group]
    stage_ids = {stage for job in jobs for stage in job["stageIds"]}
    print(f"{group}: {len(jobs)} job(s)")
    for stage in sorted(read("stages"), key=lambda item: item["stageId"]):
        if stage["stageId"] in stage_ids and stage["status"] == "COMPLETE":
            is_delta = stage.get("description", "").startswith("Delta:")
            note = " [Delta reading its log]" if is_delta else ""
            print(f"  Stage {stage['stageId']}{note}: "
                  f"{stage['numTasks']} task(s)"
                  f", shuffle write {stage['shuffleWriteRecords']} records"
                  f" / {stage['shuffleWriteBytes']} bytes"
                  f", shuffle read {stage['shuffleReadRecords']} records")


def main():
    keep_ui = "--keep-ui" in sys.argv
    spark = get_spark("phase1-spark-plans")
    context = spark.sparkContext
    try:
        silver = spark.read.format("delta").load(SILVER_TABLE)

        # 1. Time both methods, first from Azure and then from memory.
        # The first two runs are a warm-up and are not timed
        context.setJobGroup("Timing", "Timing runs")
        count_with_rdd(silver).collect()
        count_with_dataframe(silver).collect()
        azure_times = time_both(silver)

        cached = silver.select(*COLUMNS).cache()
        total_rows = cached.count()  # this fills the cache
        memory_times = time_both(cached)
        cached_lineage = count_with_rdd(cached).toDebugString().decode()
        cached.unpersist()
        empty_times = time_almost_empty_rdd(context)

        # 2. Run each method once more under its own name for the Spark UI
        context.setJobGroup("RDD", "RDD: map and reduceByKey")
        rdd = count_with_rdd(silver)
        rdd_counts = dict(rdd.collect())

        context.setJobGroup("DataFrame", "DataFrame: filter and groupBy")
        frame = count_with_dataframe(silver)
        frame_counts = {(row["category"], row["ProductBrand"]): row["count"]
                        for row in frame.collect()}

        context.setJobGroup("Check", "Count the low-satisfaction records")
        low_rows = silver.filter(
            F.col("CustomerSatisfaction") <= LOW_SCORE).count()

        # 3. The plans. explain() comes after collect(), so it shows the
        # final plan that adaptive execution really used
        lineage = rdd.toDebugString().decode("utf-8")
        plans = spark._jvm.PythonSQLUtils.explainString(
            frame._jdf.queryExecution(), "extended")
        output = (
            "Task 1.3 plans, written by 06_spark_plans.py\n\n"
            "=== RDD LINEAGE: toDebugString() ===\n" + lineage +
            "\n\n=== DATAFRAME PLANS: explain(extended=True) ===\n" + plans
        )
        account = get_setting("AZURE_STORAGE_ACCOUNT")
        PLAN_FILE.write_text(output.replace(account, "<storage-account>"),
                             encoding="utf-8")

        print("\n=== RDD LINEAGE: toDebugString() ===")
        print(lineage)
        print("\n=== DATAFRAME PLANS: explain(extended=True) ===")
        frame.explain(extended=True)

        print("=== STAGES THAT RAN (from the Spark UI) ===")
        show_stages(spark, "RDD")
        show_stages(spark, "DataFrame")

        print("\n=== TASK 1.3 RESULTS ===")
        print(f"Rows in Silver: {total_rows}")
        print(f"Rows with CustomerSatisfaction <= {LOW_SCORE}: {low_rows}")
        print(f"\n{'category':<18}{'ProductBrand':<18}{'RDD':>6}"
              f"{'DataFrame':>12}")
        for key in sorted(rdd_counts.keys() | frame_counts.keys()):
            print(f"{key[0]:<18}{key[1]:<18}{rdd_counts.get(key, 0):>6}"
                  f"{frame_counts.get(key, 0):>12}")
        print(f"{'Total':<36}{sum(rdd_counts.values()):>6}"
              f"{sum(frame_counts.values()):>12}")

        print(f"\n=== RUN TIMES ({TIMED_RUNS} runs each, after a warm-up) ===")
        show_times("Reading from Azure (includes the network):", azure_times)
        show_times("Reading from memory (cached):", memory_times)
        print("\nSame RDD steps on only three numbers (Python start-up):")
        show_time("RDD", empty_times)

        same = rdd_counts == frame_counts
        complete = sum(frame_counts.values()) == low_rows
        print("\nCheck - both methods give the same counts:", same)
        print("Check - counts add up to all low rows:", complete)
        from_memory = "CachedPartitions" in cached_lineage
        print("Check - the cached RDD runs read from memory:", from_memory)
        print("Plans saved to:", PLAN_FILE.relative_to(PROJECT_ROOT))
        if not (same and complete and from_memory):
            raise ValueError("A check failed, see above.")

        if keep_ui:
            input(f"\nSpark UI is open at {context.uiWebUrl}\n"
                  "Press Enter here when you have your screenshots: ")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
