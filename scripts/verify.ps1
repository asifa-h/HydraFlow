$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
docker compose --profile '*' config --quiet
if ($LASTEXITCODE) { throw 'Compose configuration failed' }
docker compose --profile '*' exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic hydro.water-level.raw
if ($LASTEXITCODE) { throw 'Broker verification failed' }
docker compose --profile '*' ps
