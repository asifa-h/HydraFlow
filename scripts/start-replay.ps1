param([string]$Restore)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
& .\scripts\start-stream.ps1
foreach ($t in 'hydro.replay.events','hydro.replay.validated','hydro.replay.dead-letter') {
    docker compose --profile '*' exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $t --partitions 3 --replication-factor 1
    if ($LASTEXITCODE) { throw "Topic initialization failed for $t" }
}
$cfg=docker compose --profile '*' config --format json | ConvertFrom-Json
. "$PSScriptRoot/flink-recovery.ps1"
Start-HydraFlinkJob -JobName 'HydraFlow isolated historical replay' -Class 'io.hydraflow.stream.ReplayJob' -Port $cfg.services.jobmanager.ports[0].published -Pointer '.runtime/flink-replay-restore.txt' -Restore $Restore
docker compose --profile '*' up -d --build replay
if ($LASTEXITCODE) { throw 'Replay worker startup failed' }
'enabled' | Set-Content .runtime/replay-enabled
[void][IO.Directory]::CreateDirectory((Join-Path $PWD '.runtime/monitoring'))
Copy-Item -LiteralPath .runtime/replay-enabled -Destination .runtime/monitoring/replay-enabled -Force
