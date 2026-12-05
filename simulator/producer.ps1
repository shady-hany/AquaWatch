
param(
    [ValidateSet("normal", "leak", "burst", "peak", "low_reservoir")]
    [string]$Scenario = "normal",

    [int]$DurationSeconds = 60,

    [int]$IntervalSeconds = 2
)

if ($DurationSeconds -le 0 -or $IntervalSeconds -le 0) {
    throw "Duration and interval must be positive."
}

function Get-WaterTelemetry {
    $end = [DateTime]::UtcNow.AddSeconds($DurationSeconds)

    while ([DateTime]::UtcNow -lt $end) {

        for ($i = 1; $i -le 12; $i++) {

            $zone = [int][Math]::Ceiling($i / 4.0)

            $inflow = Get-Random -Minimum 95 -Maximum 126
            $demand = Get-Random -Minimum 5 -Maximum 11
            $loss = Get-Random -Minimum 0 -Maximum 4
            $pressure = (Get-Random -Minimum 390 -Maximum 431) / 100.0
            $reservoir = 80

            if ($Scenario -eq "leak" -and $i -eq 7) {
                $loss = 25
                $pressure = 2.8
            }

            if ($Scenario -eq "burst" -and $i -eq 7) {
                $loss = 50
                $pressure = 1.1
            }

            if ($Scenario -eq "peak") {
                $demand = 30
                $pressure = 3.6
                $reservoir = 45
            }

            if ($Scenario -eq "low_reservoir" -and $zone -eq 2) {
                $reservoir = 15
            }

            $outflow = [Math]::Max(
                0, $inflow - $demand - $loss
            )

            @{
                event_id = [guid]::NewGuid().ToString()
                timestamp = [DateTime]::UtcNow.ToString("o")
                pipe_id = "PIPE-{0:D3}" -f $i
                zone_id = "ZONE-{0:D2}" -f $zone
                station_id = "STATION-{0:D2}" -f $zone
                inflow_lps = $inflow
                outflow_lps = $outflow
                expected_demand_lps = $demand
                pressure_bar = $pressure
                reservoir_level_pct = $reservoir
            } | ConvertTo-Json -Compress
        }

        Start-Sleep -Seconds $IntervalSeconds
    }
}

Write-Host "AquaWatch Simulator Started" -ForegroundColor Cyan
Write-Host "Scenario: $Scenario"
Write-Host "Duration: $DurationSeconds seconds"
Write-Host "Target pipeline: PIPE-007"

Get-WaterTelemetry |
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic water.raw

if ($LASTEXITCODE -ne 0) {
    throw "Kafka producer failed."
}

Write-Host "AquaWatch Simulator Finished" -ForegroundColor Green
