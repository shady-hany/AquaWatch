BEGIN;
CREATE TABLE IF NOT EXISTS pipe_window_metrics (
    pipe_id TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    sample_count BIGINT NOT NULL,
    avg_inflow_lps DOUBLE PRECISION,
    avg_outflow_lps DOUBLE PRECISION,
    avg_demand_lps DOUBLE PRECISION,
    avg_loss_lps DOUBLE PRECISION,
    window_loss_pct DOUBLE PRECISION,
    first_pressure_bar DOUBLE PRECISION,
    last_pressure_bar DOUBLE PRECISION,
    min_pressure_bar DOUBLE PRECISION,
    pressure_drop_bar DOUBLE PRECISION,
    min_reservoir_pct DOUBLE PRECISION,
    high_loss_samples BIGINT NOT NULL,
    pressure_drop_detected BOOLEAN NOT NULL,
    persistent_loss_detected BOOLEAN NOT NULL,
    PRIMARY KEY (pipe_id, zone_id, window_start, window_end)
);
CREATE INDEX IF NOT EXISTS idx_pipe_windows_time
    ON pipe_window_metrics (window_start DESC);
COMMIT;
