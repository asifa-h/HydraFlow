param([switch]$Browser)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
$cfg=docker compose --profile '*' config --format json | ConvertFrom-Json
$env:HYDRA_URL="http://127.0.0.1:$($cfg.services.api.ports[0].published)"
$ready=Invoke-RestMethod "$env:HYDRA_URL/api/v1/health/ready" -TimeoutSec 10
if ($ready.status -ne 'ready') { throw 'API readiness failed' }
# Persisted serving data can stay readable even when a standalone JobManager has lost its jobs.
$requiredJobs = @('HydraFlow environmental validation')
if (Test-Path '.runtime/replay-enabled') { $requiredJobs += 'HydraFlow isolated historical replay' }
$overview = "http://127.0.0.1:$($cfg.services.jobmanager.ports[0].published)/jobs/overview"
for ($attempt = 0; $attempt -lt 30; $attempt++) {
    $jobs = (Invoke-RestMethod $overview -TimeoutSec 5).jobs
    $runningNames = @($jobs | Where-Object state -eq 'RUNNING' | ForEach-Object name)
    $missing = foreach ($name in $requiredJobs) {
        if (@($runningNames -eq $name).Count -ne 1) { $name; continue }
        $job=$jobs | Where-Object { $_.name -eq $name -and $_.state -eq 'RUNNING' }
        $jobUrl="http://127.0.0.1:$($cfg.services.jobmanager.ports[0].published)/jobs/$($job.jid)"
        $tasks=(Invoke-RestMethod $jobUrl -TimeoutSec 5).vertices
        $completed=(Invoke-RestMethod "$jobUrl/checkpoints" -TimeoutSec 5).latest.completed
        if (!$tasks -or @($tasks | Where-Object status -ne 'RUNNING').Count -or !$completed) { $name }
    }
    if (!$missing.Count) { break }
    Start-Sleep -Seconds 2
}
if ($missing.Count) { throw "Expected one running and checkpointed Flink job with active operators for $($missing -join ', ')" }
Get-Content -Raw tests/end-to-end/provenance.py | docker compose --profile '*' exec -T archiver python -
if ($LASTEXITCODE) { throw 'Source to serving provenance check failed' }
if ($Browser) {
    Push-Location frontend
    try {
        npx.cmd --no-install playwright test
        if ($LASTEXITCODE) { throw 'Control Center browser test failed' }
    } finally { Pop-Location }
}
