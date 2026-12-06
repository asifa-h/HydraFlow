param([int]$TimeoutSeconds=180)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
$deadline=[datetime]::UtcNow.AddSeconds($TimeoutSeconds)
do {
    Get-Content -Raw tests/end-to-end/archive_ready.py | docker compose --profile '*' exec -T archiver python -
    if ($LASTEXITCODE -eq 0) { return }
    if ($LASTEXITCODE -ne 2) { throw 'Archive readiness probe failed' }
    Start-Sleep -Seconds 3
} while ([datetime]::UtcNow -lt $deadline)
throw 'Timed out waiting for archival of the demo sources and simulator quarantine'
