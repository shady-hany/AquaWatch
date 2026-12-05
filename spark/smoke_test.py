"""Check that the actual PySpark runtime can execute a local job."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("AquaWatchPhase2SmokeTest").getOrCreate()
try:
    spark.sparkContext.setLogLevel("WARN")
    count = spark.range(1000).count()
    assert count == 1000, f"Expected 1000, got {count}"
    print(f"AQUAWATCH_SPARK_OK: {count} rows processed; Spark {spark.version}", flush=True)
finally:
    spark.stop()
