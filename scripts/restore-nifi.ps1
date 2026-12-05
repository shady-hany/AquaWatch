$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
function D { & docker @args; if($LASTEXITCODE -ne 0){throw "Docker failed: $args"} }
$container='aquawatch-nifi-1'
$source=(Resolve-Path 'nifi/aquawatch-flow.json.gz').Path
$tmp=Join-Path ([IO.Path]::GetTempPath()) ('aw-nifi-'+[guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory $tmp | Out-Null
$backup=Join-Path $tmp 'original.json.gz'
$conf='/opt/nifi/nifi-current/conf'
# Run only after START has initialized a fresh NiFi instance.
D cp "${container}:${conf}/flow.json.gz" $backup
$fs=[IO.File]::OpenRead($backup)
try {
    $gz=New-Object IO.Compression.GZipStream($fs,[IO.Compression.CompressionMode]::Decompress)
    $reader=New-Object IO.StreamReader($gz)
    try {$current=$reader.ReadToEnd() | ConvertFrom-Json} finally {$reader.Dispose()}
} finally {$fs.Dispose()}
$r=$current.rootGroup
if(!$r){throw 'Cannot identify existing NiFi root group.'}
foreach($key in @('processors','processGroups','controllerServices','connections','inputPorts','outputPorts','funnels','remoteProcessGroups')){
    if($r.$key){throw 'Existing NiFi flow is not empty. Restore refused to protect it.'}
}
if($current.controllerServices -or $current.parameterContexts){throw 'Existing NiFi configuration is not empty.'}
Write-Host "Backup: $backup"
D stop $container
try {
    D run --rm --pull never --user 0 --volumes-from $container -v "${source}:/restore/flow.json.gz:ro" --entrypoint /bin/sh apache/nifi:2.4.0 -c 'set -e; cp /restore/flow.json.gz /opt/nifi/nifi-current/conf/flow.json.gz; chown nifi:nifi /opt/nifi/nifi-current/conf/flow.json.gz; chmod 600 /opt/nifi/nifi-current/conf/flow.json.gz'
    D start $container
} catch {
    Write-Warning "Restore failed. Original backup is at $backup. Do not delete it."
    throw
}
Write-Host 'Flow copied. Open https://localhost:8443/nifi and verify all six processors and Kafka service are running before RUN_DEMO.'
