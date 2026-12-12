param([switch]$Samples)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
if (!(Test-Path -LiteralPath 'streaming/flink-jobs/target/hydraflow-stream.jar')) {
    throw 'Build the Java reactor with the Maven package goal before checking the packaged contract.'
}
& "$PSScriptRoot/init-local.ps1"
docker compose --profile '*' up -d --wait registry
if ($LASTEXITCODE) { throw 'Apicurio startup failed' }
$options = @()
if ($Samples) { $options += '--samples' }
docker compose --profile '*' run --rm -T --no-deps --build registry-check @options
if ($LASTEXITCODE) { throw 'Schema verification failed' }
