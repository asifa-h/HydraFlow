param([switch]$EnableTest, [switch]$PrepareOnly, [switch]$LeaveRunning)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
if (!$EnableTest) { throw 'Use -EnableTest for the private CDC fixture' }
$endpoint=docker context inspect --format '{{.Endpoints.docker.Host}}'
if ($LASTEXITCODE -or $endpoint -notmatch '^(npipe|unix):' -or ($env:DOCKER_HOST -and $env:DOCKER_HOST -notmatch '^(npipe|unix):')) {throw 'Local engine required'}
$project='hydraflow-cdctest'
$envFile=Join-Path $PWD '.runtime/cdctest.env'
[void][IO.Directory]::CreateDirectory((Split-Path $envFile))
$env:COMPOSE_PROJECT_NAME=$project
$env:HYDRA_WAL_LEVEL='logical'
$env:HYDRA_KAFKA_PORT='0'
if (!(Test-Path $envFile)) {
    $keys='DB_PASSWORD','WRITER_PASSWORD','READER_PASSWORD','REPLAY_PASSWORD','CDC_PASSWORD','PROJECTION_PASSWORD'
    $values=foreach ($key in $keys) { "HYDRA_$key=$([guid]::NewGuid().ToString('N'))$([guid]::NewGuid().ToString('N'))" }
    [IO.File]::WriteAllLines($envFile,[string[]]$values,[Text.UTF8Encoding]::new($false))
}
function Invoke-CdcCompose {
    docker compose -p $project --env-file $envFile --profile '*' @args
    if ($LASTEXITCODE) {throw "CDC command failed ($($args[0]))"}
}
$cfg=Invoke-CdcCompose config --format json | ConvertFrom-Json
if ($cfg.name -ne $project -or $cfg.volumes.'postgres-data'.name -ne 'hydraflow-cdctest_postgres-data' -or $cfg.networks.default.name -ne 'hydraflow-cdctest_network') {throw 'Isolation failed'}
try {
    Invoke-CdcCompose up -d --wait connect
    if (!$PrepareOnly) {
        $testId='synthetic-'+[guid]::NewGuid().ToString('N')
        Invoke-CdcCompose run --rm --no-deps -T cdc-test seed $testId
        Invoke-CdcCompose up -d --no-deps metadata
        Invoke-CdcCompose run --rm --no-deps -T cdc-test changes $testId
        Invoke-CdcCompose restart connect
        Invoke-CdcCompose run --rm --no-deps -T cdc-test recover $testId
    }
} finally {
    if (!$LeaveRunning) { Invoke-CdcCompose stop }
}
