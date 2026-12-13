# Invoke from the original checkout after committing the revision under test.
# This script only operates on a new project. It never stops the primary project.
param([ValidateRange(20000,59000)][int]$BasePort=28500)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
foreach ($program in 'git','docker','java','javac','npm.cmd','node','curl.exe') {
    [void](Get-Command $program -ErrorAction Stop)
}
docker compose version
if ($LASTEXITCODE) { throw 'Docker Compose required' }
docker info --format 'Docker {{.ServerVersion}} / {{.NCPU}} CPUs / {{.MemTotal}} bytes'
if ($LASTEXITCODE) { throw 'Docker engine unavailable' }
$id=[guid]::NewGuid().ToString('N').Substring(0,8)
$name="hydraflow-fresh$id"
$path=Join-Path $PWD ".runtime/fresh$id"
$ports=[ordered]@{HYDRA_KAFKA_PORT=$BasePort;HYDRA_FLINK_PORT=($BasePort+1);HYDRA_API_PORT=($BasePort+2);
    HYDRA_PROMETHEUS_PORT=($BasePort+3);HYDRA_GRAFANA_PORT=($BasePort+4)}
$used=[Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port
foreach ($p in $ports.Values) { if ($used -contains $p) {throw "Port $p is occupied"} }
if (Test-Path -LiteralPath $path) { throw 'Checkout already exists' }
foreach ($kind in 'container','volume','network') {
    $matchesFound=docker $kind ls -q --filter "label=com.docker.compose.project=$name"
    if ($LASTEXITCODE -or $matchesFound) { throw 'Cannot guarantee project isolation' }
}
git -c core.longpaths=true clone --local --no-hardlinks --quiet . $path
if ($LASTEXITCODE) { throw 'Local clone failed' }
$prior=@{}
foreach ($key in (@($ports.Keys)+@('HYDRA_PROJECT','COMPOSE_PROJECT_NAME','HYDRA_BOOTSTRAP','HYDRA_URL'))) {
    $prior[$key]=[Environment]::GetEnvironmentVariable($key)
}
Push-Location $path
try {
    $env:HYDRA_PROJECT=$name
    $env:COMPOSE_PROJECT_NAME=$name
    foreach ($key in $ports.Keys) { [Environment]::SetEnvironmentVariable($key,[string]$ports[$key]) }
    Write-Output "Isolated project $name at $path"
    git rev-parse HEAD
    & .\scripts\init-local.ps1
    $settings=[IO.File]::ReadAllText((Join-Path $PWD '.env'))
    foreach ($key in $ports.Keys) { $settings=$settings -replace "(?m)^$key=\d+", "$key=$($ports[$key])" }
    [IO.File]::WriteAllText((Join-Path $PWD '.env'),$settings,[Text.UTF8Encoding]::new($false))
    $cfg=docker compose --profile '*' config --format json | ConvertFrom-Json
    if ($LASTEXITCODE -or $cfg.name -ne $name -or $cfg.networks.default.name -ne "${name}_network") { throw 'Wrong network' }
    foreach ($volume in $cfg.volumes.PSObject.Properties.Value) {
        if (!$volume.name.StartsWith("${name}_")) { throw 'Shared volume detected' }
    }
    foreach ($service in $cfg.services.PSObject.Properties.Value) {
        foreach ($binding in $service.ports) {
            if ($binding.host_ip -ne '127.0.0.1' -or @($ports.Values) -notcontains [int]$binding.published) {throw 'Unsafe port'}
        }
    }
    & .\scripts\demo.ps1
    # Wait for the scheduled DAG to publish to the serving database.
    $done=$false
    for ($i=0;$i -lt 20;$i++) {
        $runs=docker compose --profile '*' exec -T airflow airflow dags list-runs -d hydraflow_materialize -o json
        if (!$LASTEXITCODE -and ($runs -join ' ') -match '"state"\s*:\s*"success"') {
            $done=$true
            Write-Output ($runs -join ' ')
            break
        }
        Start-Sleep -Seconds 10
    }
    if (!$done) { throw 'No successful scheduled Airflow publication' }
    function Get-HydraRehearsalFingerprint {
        $sql="SELECT count(*),count(DISTINCT event_id),md5(string_agg(event_id,',' ORDER BY event_id)) FROM serving.observation"
        $facts=docker compose --profile '*' exec -T postgres psql -XAt -U hydra_admin -d hydraflow -c $sql
        if ($LASTEXITCODE -or $facts -notmatch '^([1-9]\d*)\|\1\|[0-9a-f]{32}$') { throw 'Invalid observation identity set' }
        return $facts
    }
    $before=Get-HydraRehearsalFingerprint
    $base="http://127.0.0.1:$($ports.HYDRA_API_PORT)/api/v1"
    Invoke-RestMethod "$base/overview" | ConvertTo-Json -Compress
    Invoke-RestMethod "$base/sources" | ConvertTo-Json -Compress
    Write-Output "Before stop $before"
    & .\scripts\stop.ps1
    & .\scripts\resume.ps1
    $after=Get-HydraRehearsalFingerprint
    if ($before -ne $after) { throw 'Observation set changed during restart' }
    & .\scripts\smoke-test.ps1 -Browser
    Write-Output "Persistence verified $after"
    & .\scripts\stop.ps1
    Write-Output "Rehearsal passed. Stopped $name. Volumes retained."
} finally {
    Pop-Location
    foreach ($key in $prior.Keys) { [Environment]::SetEnvironmentVariable($key,$prior[$key]) }
}
