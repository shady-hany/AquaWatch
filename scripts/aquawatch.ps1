param([Parameter(Mandatory=$true)][ValidateSet('start','demo','stop','download','export')][string]$Action)
$ErrorActionPreference='Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$root=(Get-Location).Path
$cache=Join-Path $env:USERPROFILE 'AquaWatch_Offline'
function D { & docker @args; if($LASTEXITCODE -ne 0){throw "Docker command failed (exit $LASTEXITCODE)."} }
function Ready($name,$seconds=180) {
    $until=(Get-Date).AddSeconds($seconds)
    do { $running=& docker ps --format '{{.Names}}'; if($running -contains $name){return}; Start-Sleep 2 } while((Get-Date) -lt $until)
    throw "$name is not running."
}
function Engine {
    if(!(Get-Command docker -ErrorAction SilentlyContinue)){throw 'Install Docker Desktop first, then rerun this file.'}
    $old=$ErrorActionPreference; $ErrorActionPreference='Continue'; & docker info --format '{{.ServerVersion}}' 2>$null | Out-Null; $rc=$LASTEXITCODE; $ErrorActionPreference=$old
    if($rc -ne 0){throw 'Open Docker Desktop and wait until its engine is running, then rerun.'}
}
function WaitApi {
    $until=(Get-Date).AddSeconds(180)
    do { try { $h=Invoke-RestMethod 'http://localhost:8000/api/health' -TimeoutSec 5; if($h.status -eq 'healthy'){return} } catch {}; Start-Sleep 3 } while((Get-Date) -lt $until)
    throw 'API not healthy. Run docker logs --tail 50 aquawatch-api.'
}
function EnsureEnv {
    if(!(Test-Path .env)){
        if(!(Test-Path .env.example)){throw '.env.example missing.'}
        $pw=[guid]::NewGuid().ToString('N');$np=[guid]::NewGuid().ToString('N')
        @("NIFI_USERNAME=admin","NIFI_PASSWORD=$np","POSTGRES_PASSWORD=$pw") | Set-Content .env -Encoding ASCII
        Write-Host 'Created local .env. NiFi credentials are in that file; do not share it.'
    }
}
$images=@('apache/kafka:3.9.1','apache/nifi:2.4.0','postgres:16-bookworm','apache/spark:3.5.6-python3','python:3.12-slim-bookworm')
function ExportProject {
    $desktop=[Environment]::GetFolderPath('Desktop');$dest=Join-Path $desktop ('AquaWatch_Source_'+(Get-Date -Format yyyyMMdd_HHmmss));New-Item -ItemType Directory $dest | Out-Null
    $files=@('docker-compose.yml','README.md','.env.example','.gitignore','database/schema.sql','database/windows.sql','database/connections.sql','spark/streaming_db.py','spark/streaming.py','spark/smoke_test.py','spark/ivysettings.xml','spark/window_analytics.py','spark/connection_analytics.py','spark/network_simulator.py','simulator/producer.ps1','tests/test_network_simulator.py','backend/main.py','frontend/index.html','frontend/style.css','frontend/app.js','frontend/assets/chart.umd.min.js','frontend/assets/lucide.min.js','scripts/aquawatch.ps1','START_AQUAWATCH.bat','RUN_DEMO.bat','STOP_AQUAWATCH.bat','DOWNLOAD_ALL_REQUIREMENTS.bat','EXPORT_PROJECT.bat','AUTOMATION_README.md','nifi/flow.json')
    foreach($f in $files){if(Test-Path -LiteralPath $f -PathType Leaf){$to=Join-Path $dest $f;New-Item -ItemType Directory -Force (Split-Path $to) | Out-Null;Copy-Item -LiteralPath $f -Destination $to}else{Write-Warning "Missing $f"}}
    @('NIFI_USERNAME=admin','NIFI_PASSWORD=replace-with-local-password','POSTGRES_PASSWORD=replace-with-local-password') | Set-Content (Join-Path $dest '.env.example') -Encoding ASCII
    @('.env','**/__pycache__/','spark/checkpoints/','spark/ivy-cache/','.offline/','*.zip') | Set-Content (Join-Path $dest '.gitignore') -Encoding ASCII
    Write-Host "Review source for embedded passwords before sharing: $dest" -ForegroundColor Yellow
    if(!(Test-Path (Join-Path $dest 'nifi/flow.json'))){Write-Warning 'NiFi flow export missing. This is NOT a complete portable submission.'}
    Write-Host 'No database volumes or credentials intentionally included. Review first, then zip the folder.'
    explorer.exe $dest
}
if($Action -eq 'export'){ExportProject;exit 0}
Engine
switch($Action){
'download' {
    EnsureEnv
    New-Item -ItemType Directory -Force "$cache/python-wheels","$cache/frontend" | Out-Null
    $local=D images --format '{{.Repository}}:{{.Tag}}'
    foreach($im in $images){if($local -notcontains $im){D pull $im}}
    D run --rm --pull never -v "${cache}:/offline" python:3.12-slim-bookworm python -m pip download --only-binary=:all: --dest /offline/python-wheels 'fastapi==0.165.0' 'uvicorn==0.55.0' 'psycopg[binary]==3.3.9' 'python-dotenv==1.2.4' 'pytest==9.2.0' 'httpx==0.29.0'
    if(!(Test-Path "$cache/frontend/chart.umd.min.js")){Invoke-WebRequest -UseBasicParsing 'https://cdn.jsdelivr.net/npm/chart.js@4.4.9/dist/chart.umd.min.js' -OutFile "$cache/frontend/chart.umd.min.js"}
    if(!(Test-Path "$cache/frontend/lucide.min.js")){Invoke-WebRequest -UseBasicParsing 'https://cdn.jsdelivr.net/npm/lucide@0.468.0/dist/umd/lucide.min.js' -OutFile "$cache/frontend/lucide.min.js"}
    New-Item -ItemType Directory -Force frontend/assets,spark/ivy-cache | Out-Null
    Copy-Item "$cache/frontend/*.js" frontend/assets -Force
    D compose run --rm --no-deps --pull never --entrypoint /opt/spark/bin/spark-submit -v "${root}/spark:/app" spark --master 'local[2]' --conf 'spark.jars.ivy=/app/ivy-cache' --conf 'spark.jars.ivySettings=/app/ivysettings.xml' --packages 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.postgresql:postgresql:42.7.5' /app/smoke_test.py
    D run --rm --pull never --network none -v "${cache}:/offline:ro" python:3.12-slim-bookworm python -m pip install --no-index --find-links=/offline/python-wheels fastapi uvicorn 'psycopg[binary]' pytest httpx
    Write-Host "Requirements cached in $cache and spark/ivy-cache. Docker images remain in Docker storage." -ForegroundColor Green
}
'start' {
    EnsureEnv
    foreach($f in @('spark/streaming_db.py','spark/ivy-cache/jars','backend/main.py','frontend/index.html',"$cache/python-wheels")){if(!(Test-Path $f)){throw "Missing $f. Run requirements setup first if dependencies are missing."}}
    D compose up -d --pull never --wait kafka postgres nifi
    foreach($topic in @('water.raw','water.cleaned','water.invalid')){D compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1}
    foreach($sql in @('schema.sql','windows.sql','connections.sql')){
        $table=@{'schema.sql'='telemetry_readings';'windows.sql'='pipe_window_metrics';'connections.sql'='connection_window_metrics'}[$sql]
        $exists=D compose exec -T postgres psql -U aquawatch -d aquawatch -Atc "SELECT to_regclass('public.$table') IS NOT NULL;"
        if($exists -notcontains 't'){Get-Content -Raw "database/$sql" | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U aquawatch -d aquawatch;if($LASTEXITCODE -ne 0){throw "SQL failed: $sql"}}
    }
    $running=D ps --format '{{.Names}}';$all=D ps -a --format '{{.Names}}'
    if($running -notcontains 'aquawatch-streaming'){
        if($all -contains 'aquawatch-streaming'){D rm aquawatch-streaming}
        $jars=@(Get-ChildItem spark/ivy-cache/jars -Filter *.jar -File | ForEach-Object {'/app/ivy-cache/jars/'+$_.Name})
        if(!$jars.Count){throw 'Spark JAR cache empty. Run DOWNLOAD_ALL_REQUIREMENTS.bat.'}
        D compose run -d --rm --pull never --name aquawatch-streaming --env-from-file .env --entrypoint /opt/spark/bin/spark-submit -v "${root}/spark:/app" spark --master 'local[2]' --jars ($jars -join ',') /app/streaming_db.py
    }
    if($running -notcontains 'aquawatch-api'){
        if($all -contains 'aquawatch-api'){D start aquawatch-api}else{
            $pg=(D inspect aquawatch-postgres-1 | ConvertFrom-Json);$env:DB_PASSWORD=($pg[0].Config.Env | Where-Object {$_ -like 'POSTGRES_PASSWORD=*'} | Select-Object -First 1) -replace '^POSTGRES_PASSWORD=',''
            try{D run -d --pull never --name aquawatch-api --network aquawatch_default -p '127.0.0.1:8000:8000' -e DB_PASSWORD -e DB_HOST=postgres -e DB_NAME=aquawatch -e DB_USER=aquawatch -v "${root}:/app:ro" -v "${cache}:/offline:ro" -w /app python:3.12-slim-bookworm sh -c "python -m pip install --no-index --find-links=/offline/python-wheels fastapi uvicorn 'psycopg[binary]' && python -m uvicorn backend.main:app --host 0.0.0.0 --port 8000"}finally{Remove-Item Env:DB_PASSWORD -ErrorAction SilentlyContinue}
        }
    }
    WaitApi
    $until=(Get-Date).AddSeconds(180); do { $old=$ErrorActionPreference;$ErrorActionPreference='Continue';$logs=(& docker logs aquawatch-streaming 2>&1 | Out-String);$ErrorActionPreference=$old;if($logs -match 'AQUAWATCH CONNECTION ANALYTICS STARTED'){break};Start-Sleep 3 }while((Get-Date) -lt $until)
    if($logs -notmatch 'AQUAWATCH CONNECTION ANALYTICS STARTED'){throw 'Spark startup not verified. Check docker logs aquawatch-streaming.'}
    Write-Host 'API and Spark started. NiFi flow must be configured and running (existing installation retains it).' -ForegroundColor Green
    Start-Process 'http://localhost:8000/dashboard/'
}
'demo' {
    Ready 'aquawatch-streaming' 10;WaitApi
    $before=(Invoke-RestMethod 'http://localhost:8000/api/overview').total_readings
    Write-Host "Before: $before readings. Running seven demo phases including low reservoir and recovery."
    foreach($scenario in @('normal','burst','normal','junction_leak','peak','low_reservoir','normal')){
        Write-Host "Scenario: $scenario" -ForegroundColor Cyan
        docker exec aquawatch-streaming python3 -u /app/network_simulator.py --scenario $scenario --phase-seconds 60 --interval 2 | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic water.raw
        if($LASTEXITCODE -ne 0){throw 'Kafka producer failed.'}
    }
    $after=(Invoke-RestMethod 'http://localhost:8000/api/overview').total_readings
    Write-Host "Readings before: $before; currently stored: $after. Spark may still be processing."
    if($after -le $before){Write-Warning 'No new stored readings verified yet; check NiFi and Spark logs.'}
}
'stop' {
    $running=D ps --format '{{.Names}}';foreach($n in @('aquawatch-api','aquawatch-streaming')){if($running -contains $n){D stop -t 30 $n}}
    D compose stop nifi kafka postgres
    Write-Host 'Stopped. Volumes, images and checkpoints preserved.' -ForegroundColor Green
}
}
