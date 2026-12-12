$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
& .\scripts\start.ps1
& .\scripts\start-stream.ps1
docker compose --profile '*' up -d --wait postgres archiver batch api documents airflow
if ($LASTEXITCODE) { throw 'Service recovery failed' }
if (Test-Path '.runtime/replay-enabled') { & .\scripts\start-replay.ps1 }
& .\scripts\smoke-test.ps1
