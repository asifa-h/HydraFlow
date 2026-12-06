$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$config = docker compose -p hydraflow --profile core config --format json | ConvertFrom-Json
if ($LASTEXITCODE) { throw 'Invalid Compose configuration' }
$port = [int]$config.services.kafka.ports[0].published
$running = docker compose -p hydraflow --profile '*' ps --status running -q kafka
if ($LASTEXITCODE) { throw 'Docker engine unavailable' }
if (!$running -and [Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port -contains $port) {
    throw "TCP port $port is occupied. Set HYDRA_KAFKA_PORT in .env and retry."
}
docker compose -p hydraflow --profile core up -d --wait kafka
if ($LASTEXITCODE) { throw 'HydraFlow broker failed readiness' }
docker compose -p hydraflow --profile '*' exec -T kafka sh /hydraflow/topics.sh
if ($LASTEXITCODE) { throw 'Topic initialization failed' }
