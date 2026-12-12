param([string]$Restore)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
if (!(Test-Path 'streaming/flink-jobs/target/hydraflow-stream.jar')) { throw 'Build the Maven reactor first' }
[void][IO.Directory]::CreateDirectory((Join-Path $PWD '.runtime/flink'))
$cfg=docker compose --profile '*' config --format json | ConvertFrom-Json
if ($LASTEXITCODE) { throw 'Invalid Compose configuration' }
$port=$cfg.services.jobmanager.ports[0].published
$running=docker compose --profile '*' ps --status running -q jobmanager
if (!$running -and [Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port -contains [int]$port) { throw "Flink port $port occupied" }
docker compose --profile core --profile streaming up -d jobmanager taskmanager
if ($LASTEXITCODE) { throw 'Flink startup failed' }
$ready=$false
for ($i=0; $i -lt 60; $i++) {
    try {
        $stats=Invoke-RestMethod "http://127.0.0.1:$port/overview" -TimeoutSec 3
        if ($stats.taskmanagers -gt 0) { $ready=$true; break }
    } catch { Write-Verbose $_ }
    Start-Sleep -Seconds 2
}
if (!$ready) { throw 'No Flink worker registered' }
. "$PSScriptRoot/flink-recovery.ps1"
Start-HydraFlinkJob -JobName 'HydraFlow environmental validation' -Class 'io.hydraflow.stream.StreamJob' -Port $port -Pointer '.runtime/flink-restore.txt' -Restore $Restore
