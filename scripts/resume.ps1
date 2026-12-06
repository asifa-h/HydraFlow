$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
& .\scripts\start.ps1
& .\scripts\start-stream.ps1
docker compose --profile '*' up -d --wait postgres archiver batch api airflow
if ($LASTEXITCODE) { throw 'Service recovery failed' }
& .\scripts\smoke-test.ps1
