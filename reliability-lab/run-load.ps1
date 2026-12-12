param(
    [switch]$EnableTest,
    [ValidateRange(1,10000000)][int]$Count=1000,
    [ValidateRange(1,100000)][int]$Sensors=64,
    [ValidateRange(1,10000)][int]$Rate=100,
    [ValidateRange(0,86400)][int]$Duration=0,
    [ValidateRange(1024,262144)][int]$Bytes=1280,
    [ValidateRange(0,100)][int]$Duplicates=5,
    [ValidateRange(0,100)][int]$Invalid=4,
    [ValidateRange(0,100)][int]$Late=5,
    [ValidateRange(0,100)][int]$Skew=0,
    [ValidateRange(1,10)][int]$Burst=1,
    [int]$Seed=42,
    [ValidateRange(0,86400)][int]$FailAfter=0,
    [switch]$Outages
)
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
if (!$EnableTest) { throw 'Use -EnableTest to start an isolated local lab' }
$endpoint=docker context inspect --format '{{.Endpoints.docker.Host}}'
if ($LASTEXITCODE -or $endpoint -notmatch '^(npipe|unix):' -or
    ($env:DOCKER_HOST -and $env:DOCKER_HOST -notmatch '^(npipe|unix):')) { throw 'Local engine required' }
if ($Duration) {
    if ($PSBoundParameters.ContainsKey('Count')) { throw 'Choose Count or Duration' }
    $Count=$Duration*$Rate
}
if ($Count -gt 10000000 -or $Duplicates+$Invalid+$Late -ge 100) { throw 'Invalid workload' }
if ($FailAfter -and ($FailAfter -lt 12 -or $Count/$Rate -lt $FailAfter+18)) { throw 'Allow 12s for baseline and 18s for recovery' }
if ((Get-PSDrive -Name (Get-Item .).PSDrive.Name).Free -lt (6GB+[long]$Count*($Bytes+500)*10)) { throw 'Insufficient disk reserve for experiment' }
$project='hydraflow-lab'+[guid]::NewGuid().ToString('N').Substring(0,10)
$folder=Join-Path $PWD ".runtime/experiments/$project"
[void][IO.Directory]::CreateDirectory($folder)
$enc=[Text.UTF8Encoding]::new($false)
$config=[ordered]@{project=$project;count=$Count;rate=$Rate;sensors=$Sensors;bytes=$Bytes;duplicates=$Duplicates;invalid=$Invalid;late=$Late;skew=$Skew;burst=$Burst;seed=$Seed;fail_after=$FailAfter}
[IO.File]::WriteAllText("$folder/config.json",($config | ConvertTo-Json),$enc)
$envFile=Join-Path $PWD ".runtime/experiments/$project.env"
$keys='MINIO_PASSWORD','STORE_SECRET','WRITER_PASSWORD','DB_PASSWORD','READER_PASSWORD','REPLAY_PASSWORD'
$lines=foreach ($key in $keys) {
    if ([Environment]::GetEnvironmentVariable("HYDRA_$key")) { throw 'Run without inherited database or storage credentials' }
    "HYDRA_$key=$([guid]::NewGuid().ToString('N'))$([guid]::NewGuid().ToString('N'))"
}
[IO.File]::WriteAllLines($envFile,[string[]]$lines,$enc)
function Invoke-LabCompose {
    docker compose -p $project --env-file $envFile -f reliability-lab/compose.yml --profile '*' @args
    if ($LASTEXITCODE) {throw "Lab command failed ($($args[0]))"}
}
function Invoke-LabProbe {
    Invoke-LabCompose exec -T probe python /lab/experiment.py @args
}
$cfg=Invoke-LabCompose config --format json | ConvertFrom-Json
if ($cfg.name -ne $project -or !$cfg.networks.default.internal -or $cfg.services.kafka.ports -or $cfg.services.jobmanager.ports) { throw 'Isolation failed' }
foreach ($volume in $cfg.volumes.PSObject.Properties.Value) {
    if (!$volume.name.StartsWith($project+'_')) { throw 'Non-lab volume' }
}
if (Invoke-LabCompose ps -aq) { throw 'Requires new project' }
Write-Output "Experiment $project"
try {
    Invoke-LabCompose up -d --wait kafka probe jobmanager taskmanager
    Invoke-LabProbe init
    Invoke-LabCompose exec -T jobmanager flink run -d -c io.hydraflow.stream.StreamJob /hydra-jobs/hydraflow-stream.jar
    Invoke-LabCompose exec -d probe python /lab/experiment.py stream
    $deadline=[datetime]::UtcNow.AddSeconds(180+$Count/$Rate)
    $interrupted=$false
    while (!(Test-Path "$folder/stream.json")) {
        if ([datetime]::UtcNow -gt $deadline) {throw 'Experiment timed out'}
        if ($FailAfter -and !$interrupted -and (Test-Path "$folder/ready")) {
            $interrupted=$true
            [IO.File]::WriteAllText("$folder/inject",'restart',$enc)
            Invoke-LabCompose restart taskmanager
        }
        $stats=Invoke-LabCompose stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}'
        foreach ($row in $stats) { Add-Content -LiteralPath "$folder/stats.txt" -Value "$([datetime]::UtcNow.ToString('o'))|$row" }
    }
    $report=Get-Content -Raw "$folder/stream.json" | ConvertFrom-Json
    $report | Select-Object status,acknowledged,unique_valid,unique_rejected,duplicate_outputs,missing,unexpected,peak_committed_lag,recovery_s,drain_s,error
    if ($report.status -ne 'passed') { throw "Stream check failed. See $folder/stream.json" }
    Invoke-LabProbe rebalance
    Invoke-LabCompose stop taskmanager jobmanager kafka
    Invoke-LabCompose up -d --wait batch
    if ($Outages) {
        foreach ($service in 'postgres','minio') {
            Invoke-LabCompose stop $service
            try { Invoke-LabProbe offline $service } finally { Invoke-LabCompose up -d --wait $service }
            Invoke-LabProbe online $service
        }
    }
    Invoke-LabProbe finalize
    Invoke-LabCompose exec -T probe python /lab/summarize.py /results
} finally {
    Invoke-LabCompose stop
}
