BEGIN;
CREATE TABLE IF NOT EXISTS connection_window_metrics (
    zone_id TEXT NOT NULL,
    upstream_pipe TEXT NOT NULL,
    downstream_pipe TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    sample_count BIGINT NOT NULL,
    avg_upstream_outflow_lps DOUBLE PRECISION NOT NULL,
    avg_downstream_inflow_lps DOUBLE PRECISION NOT NULL,
    avg_gap_lps DOUBLE PRECISION NOT NULL,
    gap_pct DOUBLE PRECISION,
    high_gap_samples BIGINT NOT NULL,
    persistent_gap_detected BOOLEAN NOT NULL,
    PRIMARY KEY (zone_id, upstream_pipe, downstream_pipe, window_start, window_end)
);
CREATE INDEX IF NOT EXISTS idx_connection_windows_time
    ON connection_window_metrics (window_start DESC);
CREATE OR REPLACE VIEW latest_connection_status AS
SELECT DISTINCT ON (zone_id, upstream_pipe, downstream_pipe) *
FROM connection_window_metrics
ORDER BY zone_id, upstream_pipe, downstream_pipe, window_start DESC, window_end DESC;
COMMIT;
