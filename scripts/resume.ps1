$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
& .\scripts\start.ps1
& .\scripts\start-stream.ps1
docker compose -p hydraflow --profile '*' up -d --wait postgres archiver batch api airflow
if ($LASTEXITCODE) { throw 'Service recovery failed' }
& .\scripts\smoke-test.ps1
