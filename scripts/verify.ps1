$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
docker compose -p hydraflow --profile '*' config --quiet
if ($LASTEXITCODE) { throw 'Compose configuration failed' }
docker compose -p hydraflow --profile '*' exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic hydro.water-level.raw
if ($LASTEXITCODE) { throw 'Broker verification failed' }
docker compose -p hydraflow --profile '*' ps
