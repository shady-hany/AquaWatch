# Fresh installation
Install Docker Desktop, start its engine, extract the source archive.
Run DOWNLOAD_ALL_REQUIREMENTS.bat then START_AQUAWATCH.bat.
On a fresh empty NiFi instance only, run RESTORE_NIFI.bat. It refuses a nonempty flow.
Open https://localhost:8443/nifi and use credentials from your local .env.
Verify Kafka3ConnectionService is enabled and all six processors are running;
if stopped, enable the service and start the processors using the NiFi UI.
Run RUN_DEMO.bat and verify total readings increases.
STOP_AQUAWATCH.bat stops services without deleting volumes.
Do not restore over an existing working installation.
The restoration procedure has not been tested on a fresh Windows Docker installation.
The online dashboard is a recorded synthetic snapshot, not a live backend.
