param([switch]$EnableTest)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
if (!$EnableTest) {throw 'Pass -EnableTest in development only'}
$endpoint=docker context inspect --format '{{.Endpoints.docker.Host}}'
if ($LASTEXITCODE -or $endpoint -notmatch '^(npipe|unix):' -or ($env:DOCKER_HOST -and $env:DOCKER_HOST -notmatch '^(npipe|unix):')) {throw 'Local engine required'}
function Invoke-ReplicationLab {
    docker compose -p hydraflow-replication -f reliability-lab/replication.yml --profile replication @args
    if ($LASTEXITCODE) {throw "Replication check failed at $($args[0])"}
}
$config=Invoke-ReplicationLab config --format json | ConvertFrom-Json
if (!$config.networks.default.internal -or $config.name -ne 'hydraflow-replication') {throw 'Isolation failed'}
$id=[guid]::NewGuid().ToString('N').Substring(0,16)
try {
    Invoke-ReplicationLab up -d --wait b1 b2 b3
    Invoke-ReplicationLab run --rm --no-deps -T observer before $id
    Invoke-ReplicationLab stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'
    Invoke-ReplicationLab stop b1
    try { Invoke-ReplicationLab run --rm --no-deps -T observer outage $id }
    finally { Invoke-ReplicationLab up -d --wait b1 }
    Invoke-ReplicationLab run --rm --no-deps -T observer after $id
} finally {
    Invoke-ReplicationLab stop
}
