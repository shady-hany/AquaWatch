"""Event-time sliding windows for AquaWatch's simulated telemetry.

One independent streaming query, sharing the existing SparkSession. The
existing per-event PostgreSQL query and its checkpoint are left unchanged.
"""
from pyspark.sql import functions as F


UPSERT_SQL = """
INSERT INTO pipe_window_metrics
SELECT r.* FROM jsonb_populate_recordset(
    NULL::pipe_window_metrics, CAST(? AS jsonb)
) AS r
WHERE TRUE
ON CONFLICT (pipe_id, zone_id, window_start, window_end) DO UPDATE SET
    sample_count = EXCLUDED.sample_count,
    avg_inflow_lps = EXCLUDED.avg_inflow_lps,
    avg_outflow_lps = EXCLUDED.avg_outflow_lps,
    avg_demand_lps = EXCLUDED.avg_demand_lps,
    avg_loss_lps = EXCLUDED.avg_loss_lps,
    window_loss_pct = EXCLUDED.window_loss_pct,
    first_pressure_bar = EXCLUDED.first_pressure_bar,
    last_pressure_bar = EXCLUDED.last_pressure_bar,
    min_pressure_bar = EXCLUDED.min_pressure_bar,
    pressure_drop_bar = EXCLUDED.pressure_drop_bar,
    min_reservoir_pct = EXCLUDED.min_reservoir_pct,
    high_loss_samples = EXCLUDED.high_loss_samples,
    pressure_drop_detected = EXCLUDED.pressure_drop_detected,
    persistent_loss_detected = EXCLUDED.persistent_loss_detected
"""


def build_windows(analytics):
    # Order by sensor event time, with event_id breaking timestamp ties.
    order = F.struct(F.col("event_time"), F.col("event_id"))
    grouped = (
        analytics.withWatermark("event_time", "2 minutes")
        .groupBy(F.window("event_time", "30 seconds", "10 seconds"),
                 "pipe_id", "zone_id")
        .agg(
            F.count("*").alias("sample_count"),
            F.avg("inflow_lps").alias("avg_inflow_lps"),
            F.avg("outflow_lps").alias("avg_outflow_lps"),
            F.avg("expected_demand_lps").alias("avg_demand_lps"),
            F.avg("loss_lps").alias("avg_loss_lps"),
            F.sum("inflow_lps").alias("sum_inflow"),
            F.sum("loss_lps").alias("sum_loss"),
            F.min_by("pressure_bar", order).alias("first_pressure_bar"),
            F.max_by("pressure_bar", order).alias("last_pressure_bar"),
            F.min("pressure_bar").alias("min_pressure_bar"),
            F.min("reservoir_level_pct").alias("min_reservoir_pct"),
            F.count(F.when(F.col("loss_pct") >= 15, 1)).alias("high_loss_samples"),
        )
        .withColumn("window_loss_pct", F.when(F.col("sum_inflow") > 0,
                    100.0 * F.col("sum_loss") / F.col("sum_inflow")))
        .withColumn("pressure_drop_bar", F.greatest(F.lit(0.0),
                    F.col("first_pressure_bar") - F.col("min_pressure_bar")))
        .withColumn("pressure_drop_detected", F.coalesce(
            (F.col("sample_count") >= 3) & (F.col("pressure_drop_bar") >= 1.0), F.lit(False)))
        .withColumn("persistent_loss_detected", F.coalesce(
            (F.col("sample_count") >= 3) & (F.col("window_loss_pct") >= 15)
            & (F.col("high_loss_samples") >= 3)
            & (F.col("high_loss_samples") >= 0.6 * F.col("sample_count")), F.lit(False)))
    )
    return grouped.select(
        "pipe_id", "zone_id", F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"), "sample_count",
        "avg_inflow_lps", "avg_outflow_lps", "avg_demand_lps", "avg_loss_lps",
        "window_loss_pct", "first_pressure_bar", "last_pressure_bar",
        "min_pressure_bar", "pressure_drop_bar", "min_reservoir_pct",
        "high_loss_samples", "pressure_drop_detected", "persistent_loss_detected",
    )


def start_window_query(spark, analytics, db_url, db_user, db_password):
    def save_windows(batch_df, batch_id):
        # A full aggregate snapshot for each changed window, not a delta.
        records = batch_df.toJSON().collect()
        if not records:
            return
        jvm = spark._jvm
        properties = jvm.java.util.Properties()
        properties.setProperty("user", db_user)
        properties.setProperty("password", db_password)
        properties.setProperty("connectTimeout", "10")
        connection = jvm.org.postgresql.Driver().connect(db_url, properties)
        try:
            statement = connection.prepareStatement(UPSERT_SQL)
            try:
                statement.setString(1, "[" + ",".join(records) + "]")
                written = statement.executeUpdate()
            finally:
                statement.close()
        finally:
            connection.close()
        print(f"AQUAWATCH_WINDOWS_OK | Batch {batch_id} | Upserted: {written}", flush=True)

    return (
        build_windows(analytics).writeStream
        .queryName("aquawatch_windows")
        .foreachBatch(save_windows)
        .outputMode("update")
        .option("checkpointLocation", "/app/checkpoints/windows")
        .trigger(processingTime="15 seconds")
        .start()
    )
