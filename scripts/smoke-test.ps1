param([switch]$Browser)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
$cfg=docker compose --profile '*' config --format json | ConvertFrom-Json
$env:HYDRA_URL="http://127.0.0.1:$($cfg.services.api.ports[0].published)"
$ready=Invoke-RestMethod "$env:HYDRA_URL/api/v1/health/ready" -TimeoutSec 10
if ($ready.status -ne 'ready') { throw 'API readiness failed' }
Get-Content -Raw tests/end-to-end/provenance.py | docker compose --profile '*' exec -T archiver python -
if ($LASTEXITCODE) { throw 'Source to serving provenance check failed' }
if ($Browser) {
    Push-Location frontend
    try {
        npx.cmd --no-install playwright test
        if ($LASTEXITCODE) { throw 'Control Center browser test failed' }
    } finally { Pop-Location }
}
