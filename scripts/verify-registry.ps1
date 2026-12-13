param([switch]$Samples)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
if (!(Test-Path -LiteralPath 'streaming/flink-jobs/target/hydraflow-stream.jar')) {
    throw 'Build the Java reactor with the Maven package goal before checking the packaged contract.'
}
& "$PSScriptRoot/init-local.ps1"
$postgres=docker compose --profile '*' ps --status running -q postgres
if ($postgres) {
    docker compose --profile '*' run --rm --no-deps -T registry-init
    if ($LASTEXITCODE) { throw 'Registry database initialization failed' }
    docker compose --profile '*' up -d --wait --no-deps registry
} else {
    docker compose --profile '*' up -d --wait registry
}
if ($LASTEXITCODE) { throw 'Apicurio startup failed' }
$options = @()
if ($Samples) { $options += '--samples' }
$result=docker compose --profile '*' run --rm -T --no-deps --build registry-check @options
if ($LASTEXITCODE) { throw 'Schema verification failed' }
$result | Write-Output
$artifacts=@($result | Where-Object { $_.StartsWith('{') } | ForEach-Object { $_ | ConvertFrom-Json } |
    Select-Object artifact,version,versions,sha256,compatible,breaking,optional_empty,optional_default,validated_samples,reader_checks)
if ($artifacts.Count -ne 2) { throw 'Incomplete verification output' }
$dir=[IO.Directory]::CreateDirectory((Join-Path $PWD '.runtime/reports'))
$data=@{checkedAt=[datetime]::UtcNow.ToString('o'); artifacts=$artifacts} | ConvertTo-Json -Depth 6
[IO.File]::WriteAllText((Join-Path $dir.FullName 'registry.json'),$data,[Text.UTF8Encoding]::new($false))
