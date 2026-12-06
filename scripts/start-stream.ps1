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
$jobs=(Invoke-RestMethod "http://127.0.0.1:$port/jobs/overview").jobs
if ($jobs | Where-Object { $_.name -eq 'HydraFlow environmental validation' -and $_.state -in 'RUNNING','CREATED','RESTARTING' }) { return }
if (!$Restore -and (Test-Path '.runtime/flink-restore.txt')) { $Restore=(Get-Content -Raw '.runtime/flink-restore.txt').Trim() }
$options=@()
if ($Restore) { $options=@('-s',$Restore) }
docker compose --profile '*' exec -T jobmanager flink run -d @options -c io.hydraflow.stream.StreamJob /hydra-jobs/hydraflow-stream.jar
if ($LASTEXITCODE) { throw 'Flink job submission failed' }
