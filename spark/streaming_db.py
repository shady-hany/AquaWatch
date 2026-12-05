
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

# 1. Initialize Spark
spark = (
    SparkSession.builder
    .appName("AquaWatchStreaming")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Define the incoming telemetry schema
schema = StructType([
    StructField("event_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("pipe_id", StringType()),
    StructField("zone_id", StringType()),
    StructField("station_id", StringType()),
    StructField("inflow_lps", DoubleType()),
    StructField("outflow_lps", DoubleType()),
    StructField("expected_demand_lps", DoubleType()),
    StructField("pressure_bar", DoubleType()),
    StructField("reservoir_level_pct", DoubleType())
])

# 3. Consume cleaned telemetry from Kafka
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "water.cleaned")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "5000")
    .load()
)

# 4. Parse JSON messages
readings = (
    raw_stream
    .select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data")
    )
    .select("data.*")
    .withColumn(
        "event_time",
        F.to_timestamp("timestamp")
    )
    .filter(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
    )
)

# 5. Calculate unexplained water loss
analytics = readings.withColumn(
    "loss_lps",
    F.round(
        F.col("inflow_lps")
        - F.col("outflow_lps")
        - F.col("expected_demand_lps"),
        2
    )
)

analytics = analytics.withColumn(
    "loss_pct",
    F.when(
        F.col("inflow_lps") > 0,
        F.round(
            F.col("loss_lps")
            / F.col("inflow_lps") * 100,
            2
        )
    )
)

# 6. Detect potential anomalies
analytics = (
    analytics
    .withColumn(
        "anomaly_type",
        F.when(
            (F.col("pressure_bar") <= 1.5)
            & (F.col("loss_pct") >= 15),
            "PIPE_BURST"
        )
        .when(
            F.col("loss_pct") >= 15,
            "MAJOR_LEAK"
        )
        .when(
            F.col("pressure_bar") <= 2.0,
            "LOW_PRESSURE"
        )
        .when(
            F.col("reservoir_level_pct") < 25,
            "LOW_RESERVOIR"
        )
        .when(
            F.col("loss_pct") > 5,
            "POSSIBLE_LEAK"
        )
        .when(
            F.col("loss_pct") < -5,
            "BALANCE_MISMATCH"
        )
        .when(
            F.col("inflow_lps") == 0,
            "NO_INFLOW"
        )
        .otherwise("NORMAL")
    )
    .withColumn(
        "severity",
        F.when(
            F.col("anomaly_type").isin(
                "PIPE_BURST", "MAJOR_LEAK"
            )
            | (F.col("reservoir_level_pct") < 10),
            "CRITICAL"
        )
        .when(
            F.col("anomaly_type") != "NORMAL",
            "WARNING"
        )
        .otherwise("NORMAL")
    )
    .withColumn(
        "processed_at",
        F.current_timestamp()
    )
)


# 7. Persistent PostgreSQL storage
import os

DB_URL = "jdbc:postgresql://postgres:5432/aquawatch"
DB_USER = "aquawatch"
DB_PASSWORD = os.environ["POSTGRES_PASSWORD"]

INSERT_SQL = """
INSERT INTO telemetry_readings
SELECT r.*
FROM jsonb_populate_recordset(
    NULL::telemetry_readings,
    CAST(? AS jsonb)
) AS r
WHERE TRUE
ON CONFLICT (event_id) DO NOTHING
"""


def save_batch(batch_df, batch_id):
    # Convert the bounded micro-batch into JSON records.
    records = batch_df.toJSON().collect()

    if not records:
        return

    payload = "[" + ",".join(records) + "]"

    # Use the PostgreSQL JDBC driver through Spark's JVM.
    jvm = spark._jvm

    properties = jvm.java.util.Properties()
    properties.setProperty("user", DB_USER)
    properties.setProperty("password", DB_PASSWORD)
    properties.setProperty("connectTimeout", "10")

    connection = jvm.org.postgresql.Driver().connect(
        DB_URL, properties
    )

    try:
        statement = connection.prepareStatement(INSERT_SQL)

        try:
            statement.setString(1, payload)
            inserted = statement.executeUpdate()
        finally:
            statement.close()
    finally:
        connection.close()

    print(
        f"AQUAWATCH_DB_OK | Batch {batch_id} | "
        f"Processed: {len(records)} | "
        f"Inserted: {inserted}",
        flush=True
    )


# 8. Start the database streaming sink
query = (
    analytics.writeStream
    .foreachBatch(save_batch)
    .outputMode("append")
    .option(
        "checkpointLocation",
        "/app/checkpoints/postgres"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

print("AQUAWATCH DATABASE STREAMING STARTED", flush=True)

# 9. Advanced rolling window analytics
from window_analytics import start_window_query

window_query = start_window_query(
    spark,
    analytics,
    DB_URL,
    DB_USER,
    DB_PASSWORD
)

print("AQUAWATCH WINDOW ANALYTICS STARTED", flush=True)

# Connected pipeline analytics
from connection_analytics import start_connection_query

connection_query = start_connection_query(
    spark, analytics, DB_URL, DB_USER, DB_PASSWORD
)
print("AQUAWATCH CONNECTION ANALYTICS STARTED", flush=True)
spark.streams.awaitAnyTermination()
