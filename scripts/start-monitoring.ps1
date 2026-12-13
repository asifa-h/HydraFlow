$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
& .\scripts\init-local.ps1

$running = docker compose --profile '*' ps --status running --services
if ($LASTEXITCODE) { throw 'Cannot inspect HydraFlow services' }
foreach ($service in 'api','jobmanager','taskmanager','airflow','archiver','kafka','postgres','minio') {
    if ($running -notcontains $service) { throw "$service is offline. Run scripts/resume.ps1 first." }
}

[void][IO.Directory]::CreateDirectory((Join-Path $PWD '.runtime/monitoring'))
if (Test-Path .runtime/replay-enabled) {
    Copy-Item -LiteralPath .runtime/replay-enabled -Destination .runtime/monitoring/replay-enabled -Force
}
docker compose --profile '*' up -d --build --no-deps --wait exporter prometheus grafana
if ($LASTEXITCODE) { throw 'Monitoring startup failed' }
& .\scripts\sample-resources.ps1
$watcher = Join-Path $PSScriptRoot 'sample-resources.ps1'
$log = Join-Path $PWD '.runtime/monitoring'
$arguments = @('-NoProfile','-ExecutionPolicy','Bypass','-File',('"' + $watcher + '"'),'-Watch')
Start-Process -FilePath powershell.exe -ArgumentList $arguments -WindowStyle Hidden -WorkingDirectory $PWD -RedirectStandardOutput "$log/sampler.log" -RedirectStandardError "$log/sampler-errors.log"
& .\scripts\verify-monitoring.ps1
