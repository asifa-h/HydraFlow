$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$cfg=docker compose -p hydraflow --profile '*' config --format json | ConvertFrom-Json
if ($LASTEXITCODE) { throw 'Invalid Compose configuration' }
$port=$cfg.services.jobmanager.ports[0].published
$jm=docker compose -p hydraflow --profile '*' ps --status running -q jobmanager
if ($LASTEXITCODE) { throw 'Cannot inspect the project' }
if ($jm) {
    $jobs=(Invoke-RestMethod "http://127.0.0.1:$port/jobs/overview").jobs
    foreach ($job in $jobs | Where-Object { $_.name -eq 'HydraFlow environmental validation' -and $_.state -eq 'RUNNING' }) {
        $result=docker compose -p hydraflow --profile '*' exec -T jobmanager flink stop -p file:///hydra-state/savepoints $job.jid
        if ($LASTEXITCODE) { throw 'Savepoint failed. Services are still available.' }
        $match=[regex]::Match(($result -join ' '),'file:/+hydra-state/savepoints/savepoint-[\w-]+')
        if (!$match.Success) { throw "Savepoint location missing from Flink output: $result" }
        $match.Value | Set-Content .runtime/flink-restore.txt
    }
}
docker compose -p hydraflow --profile '*' stop
if ($LASTEXITCODE) { throw 'Project stop failed' }
