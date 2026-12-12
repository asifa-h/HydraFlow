param(
    [Parameter(Mandatory)][ValidateSet('weather','history','flood','usgs','nwdp-level','nwdp-rain','nws-observation','nws-forecast','nws-alerts','simulate')][string]$Source,
    [string]$Location = 'chennai', [string]$Day, [int]$Count = 100, [int]$Seed = 42,
    [int]$Offset = 0, [int]$PageSize = 24, [int]$Sensors = 8, [int]$Rate = 100, [double]$FaultRate = 0.1
)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
$cfg = docker compose --profile core config --format json | ConvertFrom-Json
if ($LASTEXITCODE) { throw 'Cannot resolve broker configuration' }
$env:HYDRA_BOOTSTRAP = "127.0.0.1:$($cfg.services.kafka.ports[0].published)"
$arguments = @($Source,$Location)
if ($Source -in 'nwdp-level','nwdp-rain') { $arguments = @($Source,$Offset,$PageSize) }
if ($Day) { $arguments += $Day }
if ($Source -eq 'simulate') { $arguments = @($Source,$Count,$Seed,$Sensors,$Rate,$FaultRate.ToString([cultureinfo]::InvariantCulture)) }
& java '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn' -jar ingestion/java-producer/target/hydraflow-ingest.jar @arguments
if ($LASTEXITCODE) { throw "$Source ingestion failed" }
