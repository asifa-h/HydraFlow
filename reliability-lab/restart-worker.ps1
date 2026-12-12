param([switch]$EnableTest)
$ErrorActionPreference = 'Stop'
if (!$EnableTest) { throw 'Specify -EnableTest for a local development interruption' }
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/../scripts/project.ps1"

$endpoint = docker context inspect --format '{{.Endpoints.docker.Host}}'
if ($LASTEXITCODE -or $endpoint -notmatch '^(npipe|unix):' -or
    ($env:DOCKER_HOST -and $env:DOCKER_HOST -notmatch '^(npipe|unix):')) {
    throw 'This experiment requires a local Docker engine.'
}
$cfg = docker compose --profile '*' config --format json | ConvertFrom-Json
if ($LASTEXITCODE) { throw 'Invalid HydraFlow Compose configuration' }
$root = "http://127.0.0.1:$($cfg.services.jobmanager.ports[0].published)"
$jobs = (Invoke-RestMethod "$root/jobs/overview" -TimeoutSec 5).jobs
$required = [ordered]@{live='HydraFlow environmental validation'}
$replayName = 'HydraFlow isolated historical replay'
if ((Test-Path '.runtime/replay-enabled') -or ($jobs | Where-Object { $_.name -eq $replayName -and $_.state -eq 'RUNNING' })) {
    $required.replay = $replayName
    $active = docker compose --profile '*' exec -T postgres psql -At -U hydra_admin -d hydraflow -c "SELECT count(*) FROM replay.session WHERE status='running'"
    if ($LASTEXITCODE -or $active -ne '0') { throw 'Pause any running replay before interrupting its worker.' }
}

$streams = [ordered]@{}
foreach ($stream in $required.Keys) {
    $matching = @($jobs | Where-Object { $_.name -eq $required[$stream] -and $_.state -eq 'RUNNING' })
    if ($matching.Count -ne 1) { throw "Expected one running $stream job" }
    $id = $matching[0].jid
    $before = Invoke-RestMethod "$root/jobs/$id/checkpoints" -TimeoutSec 5
    if (!$before.latest.completed) { throw "Wait for a completed $stream checkpoint" }
    $streams[$stream] = [ordered]@{
        job = $id
        completedBefore = $before.latest.completed.id
        restoresBefore = $before.counts.restored
        failuresBefore = $before.counts.failed
        state = 'RUNNING'
        recovered = $false
    }
}

$report = [ordered]@{
    experiment = 'worker-restart'
    project = $projectName
    job = $streams.live.job
    started = [datetime]::UtcNow.ToString('o')
    expected = 'Each job restores its state and completes a newer checkpoint.'
    mechanism = 'Flink fixed-delay restart from retained state'
    streams = $streams
    transitions = @()
    status = 'failed'
}
$timer = [Diagnostics.Stopwatch]::StartNew()
try {
    docker compose --profile '*' restart taskmanager
    if ($LASTEXITCODE) { throw 'Worker restart failed' }
    do {
        Start-Sleep -Seconds 2
        $states = (Invoke-RestMethod "$root/jobs/overview" -TimeoutSec 5).jobs
        foreach ($stream in $streams.Keys) {
            $item = $streams[$stream]
            $state = ($states | Where-Object jid -eq $item.job).state
            if (!$state -or $state -in 'FAILED','CANCELED','FINISHED') { throw "Lost $stream job during recovery" }
            if ($state -ne $item.state) {
                $report.transitions += @{stream=$stream; state=$state; seconds=$timer.Elapsed.TotalSeconds}
                $item.state = $state
            }
            $after = Invoke-RestMethod "$root/jobs/$($item.job)/checkpoints" -TimeoutSec 5
            $restored = $after.latest.restored
            $completed = $after.latest.completed
            $item.failuresAfter = $after.counts.failed
            $item.recovered = $state -eq 'RUNNING' -and $after.counts.restored -gt $item.restoresBefore -and
                $restored.id -ge $item.completedBefore -and $completed.id -gt $restored.id -and
                $completed.latest_ack_timestamp -gt $restored.restore_timestamp
            if ($item.recovered -and !$item.seconds) {
                $item.restoreCheckpoint = $restored.id
                $item.completedAfter = $completed.id
                $item.checkpointMilliseconds = $completed.end_to_end_duration
                $item.seconds = $timer.Elapsed.TotalSeconds
            }
        }
        if (!($streams.Values | Where-Object { !$_.recovered })) {
            # Retain the live fields read by users of the original recovery report.
            $report.restoreCheckpoint = $streams.live.restoreCheckpoint
            $report.completedAfter = $streams.live.completedAfter
            $report.status = 'passed'
            $report.verifiedAt = [datetime]::UtcNow.ToString('o')
            break
        }
    } while ($timer.Elapsed.TotalSeconds -lt 180)
    if ($report.status -ne 'passed') { throw 'Recovery failed to complete within 180 seconds' }
} catch {
    $report.error = $_.Exception.Message
    throw
} finally {
    $report.seconds = $timer.Elapsed.TotalSeconds
    $folder = Join-Path $PWD '.runtime/experiments'
    [void][IO.Directory]::CreateDirectory($folder)
    $stamp = [datetime]::UtcNow.ToString('yyyyMMdd-HHmmss-fff')
    $output = $report | ConvertTo-Json -Depth 6
    [IO.File]::WriteAllText((Join-Path $folder "worker-restart-$stamp.json"), $output)
    [IO.File]::WriteAllText((Join-Path $PWD '.runtime/recovery.json'), $output)
    Write-Output $output
}
