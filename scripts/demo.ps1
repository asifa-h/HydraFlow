param([string]$WeatherLocation='chennai',[string]$FloodLocation='tiruchirappalli',[string]$HistoryDay='2015-12-01',[int]$CwcOffset=0)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
& .\scripts\init-local.ps1
& .\scripts\setup.ps1
& .\.tools\apache-maven-3.9.11\bin\mvn.cmd -B -q package
if ($LASTEXITCODE) { throw 'Java build failed' }
& .\scripts\spark-deps.ps1
Push-Location frontend
try {
    npm.cmd ci --no-audit --no-fund
    if ($LASTEXITCODE) { throw 'Frontend dependency installation failed' }
    npm.cmd run build
    if ($LASTEXITCODE) { throw 'Frontend build failed' }
} finally { Pop-Location }
& .\scripts\start.ps1
& .\scripts\start-stream.ps1
& .\scripts\ingest.ps1 weather $WeatherLocation
& .\scripts\ingest.ps1 flood $FloodLocation
& .\scripts\ingest.ps1 history chennai -Day $HistoryDay
& .\scripts\ingest.ps1 usgs USGS-02292740
& .\scripts\ingest.ps1 nwdp-level -PageSize 8 -Offset $CwcOffset
& .\scripts\ingest.ps1 nwdp-rain -PageSize 8 -Offset $CwcOffset
& .\scripts\ingest.ps1 simulate -Count 25 -Seed 17 -Sensors 4 -FaultRate 0.4
docker compose --profile '*' up -d --build archiver postgres api documents batch
if ($LASTEXITCODE) { throw 'Lakehouse or serving startup failed' }
& .\scripts\wait-archive.ps1
& .\scripts\run-batch.ps1
docker compose --profile '*' up -d airflow
if ($LASTEXITCODE) { throw 'Airflow startup failed' }
& .\scripts\smoke-test.ps1 -Browser
