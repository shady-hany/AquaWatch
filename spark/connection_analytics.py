"""Compare synchronized upstream/downstream measurements in rolling windows.

Only connected simulator events qualify. The first aggregation is stateful;
matching and scoring use the complete changed-window snapshot in foreachBatch.
This avoids falsely comparing different timestamps or incomplete sensor pairs.
"""
from pyspark.sql import functions as F

UPSERT_SQL = """
INSERT INTO connection_window_metrics
SELECT r.* FROM jsonb_populate_recordset(
    NULL::connection_window_metrics, CAST(? AS jsonb)
) AS r WHERE TRUE
ON CONFLICT (zone_id, upstream_pipe, downstream_pipe, window_start, window_end)
DO UPDATE SET
    sample_count = EXCLUDED.sample_count,
    avg_upstream_outflow_lps = EXCLUDED.avg_upstream_outflow_lps,
    avg_downstream_inflow_lps = EXCLUDED.avg_downstream_inflow_lps,
    avg_gap_lps = EXCLUDED.avg_gap_lps,
    gap_pct = EXCLUDED.gap_pct,
    high_gap_samples = EXCLUDED.high_gap_samples,
    persistent_gap_detected = EXCLUDED.persistent_gap_detected
"""


def build_connection_windows(analytics):
    return (
        analytics.withColumn('snapshot_id', F.regexp_extract(
            'event_id', r'^(net-[0-9a-f]{32}-[0-9]+)-PIPE-[0-9]+$', 1))
        .filter(F.col('snapshot_id') != '')
        .withWatermark('event_time', '2 minutes')
        .groupBy(F.window('event_time', '30 seconds', '10 seconds'), 'zone_id')
        .agg(F.collect_list(F.struct('snapshot_id', 'pipe_id', 'event_time',
                                    'inflow_lps', 'outflow_lps')).alias('readings'))
    )


def score_windows(batch_df, mapping):
    # A pair is matched only when BOTH sensors are present in the same snapshot.
    keys = ['zone_id', 'upstream_pipe', 'downstream_pipe', 'window_start', 'window_end']
    rows = (batch_df.select('zone_id', F.col('window.start').alias('window_start'),
                           F.col('window.end').alias('window_end'), F.explode('readings').alias('r'))
            .select('zone_id', 'window_start', 'window_end', 'r.*'))
    pairs = (rows.join(F.broadcast(mapping), ['zone_id', 'pipe_id'])
             .groupBy(*keys, 'snapshot_id', 'event_time')
             .agg(F.max(F.when(F.col('side') == 'up', F.col('outflow_lps'))).alias('up_flow'),
                  F.max(F.when(F.col('side') == 'down', F.col('inflow_lps'))).alias('down_flow'))
             .filter(F.col('up_flow').isNotNull() & F.col('down_flow').isNotNull())
             .withColumn('gap', F.col('up_flow') - F.col('down_flow')))
    metrics = (pairs.groupBy(*keys)
               .agg(F.count('*').alias('sample_count'),
                    F.avg('up_flow').alias('avg_upstream_outflow_lps'),
                    F.avg('down_flow').alias('avg_downstream_inflow_lps'),
                    F.avg('gap').alias('avg_gap_lps'),
                    F.sum('up_flow').alias('sum_up'), F.sum('gap').alias('sum_gap'),
                    F.count(F.when((F.col('up_flow') > 0) &
                                   (F.col('gap') >= 0.10 * F.col('up_flow')), 1)).alias('high_gap_samples'))
               .withColumn('gap_pct', F.when(F.col('sum_up') > 0,
                                            100.0 * F.col('sum_gap') / F.col('sum_up')))
               .withColumn('persistent_gap_detected', F.coalesce(
                   (F.col('sample_count') >= 3) & (F.col('gap_pct') >= 10) &
                   (F.col('high_gap_samples') >= 3) &
                   (F.col('high_gap_samples') >= 0.6 * F.col('sample_count')), F.lit(False))))
    return metrics.select(*keys, 'sample_count', 'avg_upstream_outflow_lps',
                          'avg_downstream_inflow_lps', 'avg_gap_lps', 'gap_pct',
                          'high_gap_samples', 'persistent_gap_detected')


def start_connection_query(spark, analytics, db_url, db_user, db_password):
    edges = []
    for zone in range(1, 4):
        for i in range(4 * (zone - 1) + 1, 4 * zone):
            z, up, down = f'ZONE-{zone:02d}', f'PIPE-{i:03d}', f'PIPE-{i+1:03d}'
            edges.extend([(z, up, up, down, 'up'), (z, down, up, down, 'down')])
    mapping = spark.createDataFrame(edges, ['zone_id', 'pipe_id', 'upstream_pipe', 'downstream_pipe', 'side'])

    def save_connections(batch_df, batch_id):
        records = score_windows(batch_df, mapping).toJSON().collect()
        if not records:
            return
        jvm = spark._jvm
        props = jvm.java.util.Properties()
        props.setProperty('user', db_user)
        props.setProperty('password', db_password)
        props.setProperty('connectTimeout', '10')
        connection = jvm.org.postgresql.Driver().connect(db_url, props)
        try:
            statement = connection.prepareStatement(UPSERT_SQL)
            try:
                statement.setString(1, '[' + ','.join(records) + ']')
                written = statement.executeUpdate()
            finally:
                statement.close()
        finally:
            connection.close()
        print(f'AQUAWATCH_CONNECTIONS_OK | Batch {batch_id} | Upserted: {written}', flush=True)

    return (build_connection_windows(analytics).writeStream
            .queryName('aquawatch_connections').foreachBatch(save_connections)
            .outputMode('update').option('checkpointLocation', '/app/checkpoints/connections')
            .trigger(processingTime='20 seconds').start())
