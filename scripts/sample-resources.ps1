param([switch]$Watch)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"

# Sample from the host so no service needs a mounted Docker socket.
$folder = Join-Path $PWD '.runtime/monitoring'
[void][IO.Directory]::CreateDirectory($folder)
$target = Join-Path $folder 'resources.json'
$units = @{ B=1; kB=1000; MB=1000000; GB=1000000000; KiB=1KB; MiB=1MB; GiB=1GB }
$culture = [Globalization.CultureInfo]::InvariantCulture

function Write-HydraResourceSample {
    $rows = docker compose --profile '*' stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}'
    if ($LASTEXITCODE) { throw 'Compose resource sampling failed' }
    $containers = foreach ($line in $rows) {
        $name, $cpu, $usage = $line.Split('|')
        if ($name -notmatch "^$projectName-(?<service>[a-z0-9-]+)-[0-9]+$") { continue }
        $service = $Matches.service
        if ($usage -notmatch '^(?<value>[0-9.]+)(?<unit>[a-zA-Z]+) /' -or !$units.ContainsKey($Matches.unit)) {
            throw "Unknown Compose memory units for $service"
        }
        [pscustomobject]@{
            service = $service
            cpu = [double]::Parse($cpu.TrimEnd('%'), $culture)
            bytes = [long]([double]::Parse($Matches.value, $culture) * $units[$Matches.unit])
        }
    }
    if (!$containers) { throw 'No project containers returned statistics' }
    $taskCounts = Get-Content -Raw monitoring/airflow_sample.py | docker compose --profile '*' exec -T airflow python -
    if ($LASTEXITCODE) { throw 'Airflow task sampling failed' }
    $tasks = $taskCounts | ConvertFrom-Json
    $bytes = Get-Content -Raw monitoring/storage_sample.py | docker compose --profile '*' exec -T archiver python -
    if ($LASTEXITCODE -or $bytes -notmatch '^\d+$') { throw 'Bucket sampling failed' }
    $sample = @{
        timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        containers = @($containers)
        success = [int]$tasks.success
        failed = [int]$tasks.failed
        storage = [long]$bytes
    }
    $temporary = "$target.$([guid]::NewGuid()).tmp"
    [IO.File]::WriteAllText($temporary, ($sample | ConvertTo-Json -Depth 4 -Compress))
    if ([IO.File]::Exists($target)) {
        [IO.File]::Replace($temporary, $target, [System.Management.Automation.Language.NullString]::Value)
    } else { [IO.File]::Move($temporary, $target) }
}

if (!$Watch) { Write-HydraResourceSample; return }
$lockFile = Join-Path $folder 'sampler.lock'
try { $lock = [IO.File]::Open($lockFile, 'OpenOrCreate', 'ReadWrite', 'None') }
catch [IO.IOException] { return } # A sampler already owns this checkout.
try {
    while ($true) {
        $exporter = docker compose --profile '*' ps --status running -q exporter
        if ($LASTEXITCODE -or !$exporter) { break }
        try { Write-HydraResourceSample }
        catch { Write-Warning "Resource sample failed: $($_.Exception.Message)" }
        Start-Sleep -Seconds 45
    }
} finally { $lock.Dispose() }
