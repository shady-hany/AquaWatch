import os
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles

app = FastAPI(
    title="AquaWatch API",
    description="Municipal Water Pipeline Monitoring",
    version="1.0.0",
)


def read(sql, params=()):
    with psycopg.connect(
        host=os.getenv("DB_HOST", "postgres"),
        port=5432,
        dbname=os.getenv("DB_NAME", "aquawatch"),
        user=os.getenv("DB_USER", "aquawatch"),
        password=os.environ["DB_PASSWORD"],
        connect_timeout=5,
        row_factory=dict_row,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute(sql, params)
            return cur.fetchall()


@app.get("/api/health")
def health():
    try:
        read("SELECT 1")
        return {"status": "healthy", "database": "connected"}
    except psycopg.Error:
        raise HTTPException(503, "Database unavailable")


@app.get("/api/overview")
def overview():
    return read("""
        SELECT COUNT(*) AS total_readings,
        COUNT(DISTINCT pipe_id) AS pipelines,
        COUNT(DISTINCT zone_id) AS zones,
        COUNT(*) FILTER (
            WHERE anomaly_type <> 'NORMAL'
        ) AS anomalous_readings,
        MIN(pressure_bar) AS min_pressure,
        MIN(reservoir_level_pct) AS min_reservoir,
        MAX(event_time) AS last_reading,
        (SELECT COUNT(*) FROM pipe_window_metrics)
            AS pipe_windows,
        (SELECT COUNT(*) FROM connection_window_metrics)
            AS connection_windows
        FROM telemetry_readings
    """)[0]


@app.get("/api/pipes")
def pipes():
    return read("""
        SELECT DISTINCT ON (pipe_id) *
        FROM telemetry_readings
        ORDER BY pipe_id, event_time DESC
    """)


@app.get("/api/anomalies")
def anomalies():
    return read("""
        SELECT anomaly_type, COUNT(*) AS readings
        FROM telemetry_readings
        GROUP BY anomaly_type
        ORDER BY readings DESC
    """)


@app.get("/api/alerts")
def alerts(limit: int = Query(100, ge=1, le=500)):
    return read("""
        SELECT * FROM telemetry_readings
        WHERE anomaly_type <> 'NORMAL'
        ORDER BY event_time DESC LIMIT %s
    """, (limit,))


@app.get("/api/connections")
def connections():
    return read("""
        SELECT DISTINCT ON (upstream_pipe, downstream_pipe) *
        FROM connection_window_metrics
        ORDER BY upstream_pipe, downstream_pipe, window_end DESC
    """)


@app.get("/api/connection-alerts")
def connection_alerts():
    return read("""
        SELECT * FROM connection_window_metrics
        WHERE persistent_gap_detected = TRUE
        ORDER BY window_end DESC LIMIT 100
    """)


@app.get("/api/windows")
def windows(limit: int = Query(100, ge=1, le=500)):
    return read("""
        SELECT * FROM pipe_window_metrics
        ORDER BY window_end DESC LIMIT %s
    """, (limit,))


@app.get("/api/reservoir")
def reservoir(minutes: int = Query(60, ge=5, le=1440)):
    return read("""
        SELECT date_trunc('minute', event_time) AS minute,
               zone_id,
               AVG(reservoir_level_pct) AS reservoir,
               AVG(expected_demand_lps) AS demand
        FROM telemetry_readings
        WHERE event_time >= (
            SELECT MAX(event_time) FROM telemetry_readings
        ) - (%s * INTERVAL '1 minute')
        GROUP BY 1, 2
        ORDER BY 1, 2
    """, (minutes,))


@app.get("/api/history")
def history(
    pipe_id: str = "PIPE-007",
    limit: int = Query(120, ge=1, le=1000)
):
    return read("""
        SELECT * FROM (
            SELECT event_time, pressure_bar, inflow_lps,
                   outflow_lps, loss_pct, reservoir_level_pct
            FROM telemetry_readings
            WHERE pipe_id = %s
            ORDER BY event_time DESC LIMIT %s
        ) AS recent ORDER BY event_time
    """, (pipe_id, limit))


frontend = Path("/app/frontend")

if frontend.is_dir():
    app.mount(
        "/dashboard",
        StaticFiles(directory=frontend, html=True),
        name="dashboard"
    )
