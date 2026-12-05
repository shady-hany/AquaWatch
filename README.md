# AquaWatch

Real-time Municipal Water Pipeline Leak Anomaly Detection

AquaWatch is a Big Data application for monitoring water flow, pressure, connected pipeline segments and reservoir supply using synthetic sensor telemetry.

## Architecture

Simulator -> Kafka -> NiFi -> Kafka -> Spark Streaming -> PostgreSQL -> FastAPI -> Dashboard

## Technologies

- Apache Kafka 3.9.1
- Apache NiFi 2.4.0
- Apache Spark 3.5.6
- PostgreSQL 16
- Python 3.12
- FastAPI
- HTML, CSS and JavaScript
- Chart.js
- Docker Compose

## Features

- Real-time sensor telemetry processing
- Pipe burst and major leak detection
- Connected pipeline flow comparison
- Rolling window analytics
- Reservoir and peak demand monitoring
- Interactive pipeline network
- Historical anomaly alerts
- Automated Windows startup and shutdown

## Verified Results

Results recorded on December 7, 2026 ( My Birth Day) :

| Metric | Result |
|---|---:|
| Sensor readings | 7,669 |
| Monitored pipelines | 12 |
| Distribution zones | 3 |
| Anomalous readings | 350 |
| Normal readings | 7,319 |
| Pipe burst readings | 154 |
| Low reservoir readings | 180 |
| Major leak readings | 16 |
| Pipe analytical windows | 1,827 |
| Connection analytical windows | 855 |
| Persistent leak windows | 8 |
| Minimum pressure | 1.10 bar |
| Minimum reservoir level | 15% |
| Unit tests passed | 4/4 |
| API endpoint tests passed | 10/10 |

All measurements were generated using simulated sensor telemetry.

## Local Installation

Install Docker Desktop with the WSL 2 backend and start its engine.

Run the following Windows batch files:

1. DOWNLOAD_ALL_REQUIREMENTS.bat
2. START_AQUAWATCH.bat
3. Configure or restore the NiFi flow.
4. RUN_DEMO.bat

Open the dashboard at:

http://localhost:8000/dashboard/

Use STOP_AQUAWATCH.bat to stop the application safely.

The download script is required for first-time installation only, unless local dependencies are missing.

## Online Demo

The hosted dashboard displays recorded simulation results.
The complete real-time processing system runs locally using Docker.

## Academic Information

Helwan University
Faculty of Computers and Artificial Intelligence
Big Data - Project 14

## Data Source

Synthetic water distribution network telemetry.
No actual municipal sensor data is claimed.

## Public Demo

https://shady-hany.github.io/AquaWatch/

## NiFi Setup on a New Computer

After downloading requirements and starting the services,
run RESTORE_NIFI.bat on a fresh empty NiFi installation.

See docs/NIFI_SETUP.md for verification instructions.
