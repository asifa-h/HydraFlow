# A clean stop writes a savepoint URI. A running job records its ID and original restore URI.
function Get-HydraRestorePath([string]$Pointer) {
    if (!(Test-Path -LiteralPath $Pointer)) { return }
    $record = ([string](Get-Content -Raw -LiteralPath $Pointer)).Trim()
    if (!$record) { throw "Empty Flink recovery record in $Pointer" }
    if (!$record.StartsWith('{')) { return $record }

    $state = $record | ConvertFrom-Json
    if ($state.job_id -notmatch '^[0-9a-f]{32}$') { throw "Invalid job ID in $Pointer" }
    $directory = Join-Path '.runtime/flink/checkpoints' $state.job_id
    if (Test-Path -LiteralPath $directory) {
        $completed = Get-ChildItem -Directory -LiteralPath $directory |
            Where-Object { $_.Name -match '^chk-[0-9]+$' -and (Test-Path -LiteralPath (Join-Path $_.FullName '_metadata')) } |
            Sort-Object { [long]$_.Name.Substring(4) } -Descending |
            Select-Object -First 1
        if ($completed) { return "file:///hydra-state/checkpoints/$($state.job_id)/$($completed.Name)" }
    }
    return $state.restore
}

function Start-HydraFlinkJob([string]$JobName, [string]$Class, [int]$Port, [string]$Pointer, [string]$Restore) {
    $base = "http://127.0.0.1:$Port"
    $active = @((Invoke-RestMethod "$base/jobs/overview").jobs | Where-Object {
        $_.name -eq $JobName -and $_.state -in 'INITIALIZING','CREATED','RUNNING','RESTARTING','RECONCILING'
    })
    if ($active.Count -gt 1) { throw "Multiple active jobs named $JobName" }
    if ($active.Count -eq 1) {
        $jobId = $active[0].jid
        $Restore = (Invoke-RestMethod "$base/jobs/$jobId/checkpoints").latest.restored.external_path
    } else {
        if (!$Restore) { $Restore = Get-HydraRestorePath $Pointer }
        $options = @()
        if ($Restore) { $options = @('-s', $Restore) }
        $output = docker compose --profile '*' exec -T jobmanager flink run -d @options -c $Class /hydra-jobs/hydraflow-stream.jar
        if ($LASTEXITCODE) { throw "Submission failed for $JobName from '$Restore'" }
        $match = [regex]::Match(($output -join ' '), 'JobID ([0-9a-f]{32})')
        if (!$match.Success) { throw "Cannot identify the submitted job: $output" }
        $jobId = $match.Groups[1].Value
        Write-Output "$JobName submitted as $jobId from '$Restore'"
    }
    if ($jobId -notmatch '^[0-9a-f]{32}$') { throw "Invalid job ID returned for $JobName" }
    $record = @{job_id=$jobId; restore=$Restore} | ConvertTo-Json -Compress
    Set-HydraFlinkPointer $Pointer $record
}

function Set-HydraFlinkPointer([string]$Pointer, [string]$Record) {
    $path = [IO.Path]::GetFullPath((Join-Path $PWD $Pointer))
    $temporary = "$path.$([guid]::NewGuid()).tmp"
    [IO.File]::WriteAllText($temporary, $record)
    if ([IO.File]::Exists($path)) {
        [IO.File]::Replace($temporary, $path, [System.Management.Automation.Language.NullString]::Value)
    } else { [IO.File]::Move($temporary, $path) }
}
