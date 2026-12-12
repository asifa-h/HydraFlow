$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
. "$PSScriptRoot/flink-recovery.ps1"
$cfg=docker compose --profile '*' config --format json | ConvertFrom-Json
if ($LASTEXITCODE) { throw 'Invalid Compose configuration' }
$worker=docker compose --profile '*' ps --status running -q replay
if ($worker) {
    docker compose --profile '*' exec -T replay python -c "from backend.replay import pause_running; pause_running()"
    if ($LASTEXITCODE) { throw 'Could not pause active replay sessions' }
}
$jm=docker compose --profile '*' ps --status running -q jobmanager
if ($LASTEXITCODE) { throw 'Cannot inspect the project' }
if ($jm) {
    $port=$cfg.services.jobmanager.ports[0].published
    $jobs=(Invoke-RestMethod "http://127.0.0.1:$port/jobs/overview").jobs
    $pointers=@{'HydraFlow environmental validation'='.runtime/flink-restore.txt';'HydraFlow isolated historical replay'='.runtime/flink-replay-restore.txt'}
    foreach ($job in $jobs | Where-Object { $pointers.ContainsKey($_.name) -and $_.state -eq 'RUNNING' }) {
        $result=docker compose --profile '*' exec -T jobmanager flink stop -p file:///hydra-state/savepoints $job.jid
        if ($LASTEXITCODE) { throw 'Flink savepoint failed. See the job exceptions before stopping services.' }
        $match=[regex]::Match(($result -join ' '),'file:/+hydra-state/savepoints/savepoint-[\w-]+')
        if (!$match.Success) { throw "Savepoint location missing from Flink output: $result" }
        Set-HydraFlinkPointer -Pointer $pointers[$job.name] -Record $match.Value
    }
}
docker compose --profile '*' stop
if ($LASTEXITCODE) { throw 'Project stop failed' }
