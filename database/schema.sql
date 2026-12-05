
CREATE TABLE IF NOT EXISTS telemetry_readings (
    event_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    pipe_id TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    station_id TEXT NOT NULL,

    inflow_lps DOUBLE PRECISION NOT NULL,
    outflow_lps DOUBLE PRECISION NOT NULL,
    expected_demand_lps DOUBLE PRECISION NOT NULL,
    pressure_bar DOUBLE PRECISION NOT NULL,
    reservoir_level_pct DOUBLE PRECISION NOT NULL,

    loss_lps DOUBLE PRECISION,
    loss_pct DOUBLE PRECISION,
    anomaly_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_time
ON telemetry_readings (event_time DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_pipe
ON telemetry_readings (pipe_id, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_anomaly
ON telemetry_readings (anomaly_type);

CREATE OR REPLACE VIEW latest_pipe_status AS
SELECT DISTINCT ON (pipe_id) *
FROM telemetry_readings
ORDER BY pipe_id, event_time DESC, event_id DESC;

CREATE OR REPLACE VIEW active_alerts AS
SELECT *
FROM latest_pipe_status
WHERE anomaly_type <> 'NORMAL'
   OR severity <> 'NORMAL';

CREATE OR REPLACE VIEW anomaly_summary AS
SELECT
    anomaly_type,
    severity,
    COUNT(*) AS total_events
FROM telemetry_readings
GROUP BY anomaly_type, severity;

CREATE OR REPLACE VIEW zone_summary AS
SELECT
    zone_id,
    COUNT(*) AS total_readings,
    AVG(pressure_bar) AS avg_pressure,
    AVG(loss_pct) AS avg_loss_pct,
    AVG(reservoir_level_pct) AS avg_reservoir_level
FROM telemetry_readings
GROUP BY zone_id;
