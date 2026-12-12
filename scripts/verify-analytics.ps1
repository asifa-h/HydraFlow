$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"

function Invoke-TrinoScalar([string]$Sql) {
    $rows = @(docker compose --profile '*' exec -T trino trino --output-format TSV --execute $Sql)
    if ($LASTEXITCODE) { throw "Trino query failed: $Sql" }
    if ($rows.Count -ne 1) { throw "Expected one result row, received $($rows.Count)" }
    return $rows[0].Trim()
}

function Invoke-Dbt([string[]]$Arguments) {
    docker compose --profile '*' run --rm --no-deps -T dbt @Arguments
    if ($LASTEXITCODE) { throw "dbt failed: $Arguments" }
}

docker compose --profile '*' up -d --wait trino
if ($LASTEXITCODE) { throw 'Trino failed readiness' }
$sql = 'SELECT id, observations, silver_snapshot, gold_snapshot, (SELECT count(*) FROM serving.observation) ' +
       'FROM serving.batch_run ORDER BY finished DESC LIMIT 1'
$receipt = docker compose --profile '*' exec -T postgres psql -At -v ON_ERROR_STOP=1 -U hydra_admin -d hydraflow -c $sql
if ($LASTEXITCODE -or !$receipt) { throw 'A successfully published Spark batch is required' }
$batchId, $published, $silverId, $goldId, $serving = $receipt.Trim().Split('|')
if ($silverId -notmatch '^\d+$' -or $goldId -notmatch '^\d+$') { throw 'Invalid Iceberg snapshot IDs' }
$silver = "hydro.silver.measurements FOR VERSION AS OF $silverId"
$gold = "hydro.gold.daily FOR VERSION AS OF $goldId"
$revisions = Invoke-TrinoScalar "SELECT count(*) FROM $silver"
$real = Invoke-TrinoScalar "SELECT count(distinct logical_id) FROM $silver WHERE origin <> 'synthetic'"
$samples = Invoke-TrinoScalar "SELECT sum(samples) FROM $gold"
if ($revisions -ne $published -or $serving -ne $published) { throw "Revision mismatch: Silver $revisions, published $published, serving $serving" }
if ($samples -ne $real) { throw "Gold contains $samples samples for $real distinct real measurements" }
Write-Output "Batch $batchId verified: Silver $silverId ($revisions revisions), Gold $goldId ($samples real samples)."

docker compose --profile '*' build dbt
if ($LASTEXITCODE) { throw 'dbt image build failed' }
Invoke-Dbt @('build')
Invoke-Dbt @('build','--select','stg_revision_quality+')
Invoke-Dbt @('source','freshness')
Invoke-Dbt @('docs','generate')

foreach ($file in Get-ChildItem analytics/sql -Filter '*.sql' | Sort-Object Name) {
    $query = [IO.File]::ReadAllText($file.FullName)
    $results = docker compose --profile '*' exec -T trino trino --output-format JSON --execute $query | Measure-Object
    if ($LASTEXITCODE) { throw "Trino example failed: $($file.Name)" }
    Write-Output "$($file.Name): $($results.Count) rows"
}
