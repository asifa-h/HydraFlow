param([switch]$RunDag, [switch]$Restart, [switch]$Dbt)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
function Invoke-LineageCompose {
    docker compose --profile '*' @args
    if ($LASTEXITCODE) {throw "Lineage command failed ($($args[0]))"}
}
& .\scripts\init-local.ps1
# A working core stack must already be ready. Do not recreate its dependencies.
Invoke-LineageCompose run --rm -T --no-deps lineage-init
Invoke-LineageCompose up -d --no-deps --wait marquez
if ($RunDag) {
    & .\scripts\lineage-deps.ps1
    Invoke-LineageCompose build lineage-airflow
    try {
        Invoke-LineageCompose up -d --no-deps lineage-batch
        Invoke-LineageCompose run --rm -T --no-deps lineage-airflow
    } finally {
        Invoke-LineageCompose stop lineage-batch
    }
}
if ($Dbt) {
    Invoke-LineageCompose build dbt
    Invoke-LineageCompose build lineage-dbt
    try {
        Invoke-LineageCompose up -d --no-deps --wait trino
        Invoke-LineageCompose run --rm -T --no-deps lineage-dbt build
    } finally { Invoke-LineageCompose stop trino }
}
if ($Restart) {
    Invoke-LineageCompose restart marquez
    Invoke-LineageCompose up -d --no-deps --wait marquez
}
Get-Content -Raw backend/lineage.py | docker compose --profile '*' exec -T api python -
if ($LASTEXITCODE) {throw 'Dataset lineage check failed'}
