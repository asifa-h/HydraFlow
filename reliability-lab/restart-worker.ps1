$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "./scripts/project.ps1"
$cfg=docker compose --profile '*' config --format json | ConvertFrom-Json
$root="http://127.0.0.1:$($cfg.services.jobmanager.ports[0].published)"
$jobs=@((Invoke-RestMethod "$root/jobs/overview").jobs | Where-Object { $_.state -eq 'RUNNING' -and $_.name -eq 'HydraFlow environmental validation' })
if ($jobs.Count -ne 1) { throw 'Expected exactly one active HydraFlow validation job' }
$url="$root/jobs/$($jobs[0].jid)/checkpoints"
$before=Invoke-RestMethod $url
if ($before.counts.completed -lt 1) { throw 'Wait for a completed checkpoint' }
$t=[Diagnostics.Stopwatch]::StartNew()
docker compose --profile '*' restart taskmanager
if ($LASTEXITCODE) { throw 'Worker restart failed' }
do {
    Start-Sleep -Seconds 2
    $after=Invoke-RestMethod $url
    $state=(Invoke-RestMethod "$root/jobs/$($jobs[0].jid)").state
    if ($state -eq 'FAILED') { throw 'Stream job failed during recovery' }
    if ($after.counts.restored -gt $before.counts.restored -and $after.counts.completed -gt $before.counts.completed -and $state -eq 'RUNNING') {
        $report=[ordered]@{experiment='worker-restart';job=$jobs[0].jid;restoreCheckpoint=$after.latest.restored.id;completedAfter=$after.latest.completed.id;seconds=$t.Elapsed.TotalSeconds;verifiedAt=[datetime]::UtcNow.ToString('o')}
        $report | ConvertTo-Json | Tee-Object -FilePath .runtime/recovery.json
        return
    }
} while ($t.Elapsed.TotalSeconds -lt 180)
throw 'No verified checkpoint restore and subsequent completion within 180 seconds'
