# Export only reconciled scalar metrics. Never expose raw ledgers, environment files or logs.
$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$dir=[IO.Directory]::CreateDirectory((Join-Path $PWD '.runtime/reports'))
$runs = @(
    if (Test-Path .runtime/experiments) {
        foreach ($lab in (Get-ChildItem .runtime/experiments -Directory -Filter 'hydraflow-lab*')) {
            $file=Join-Path $lab.FullName 'report.json'
            if (!(Test-Path -LiteralPath $file -PathType Leaf)) { continue }
            $report=Get-Content -LiteralPath $file -Raw -Encoding UTF8 | ConvertFrom-Json
            $s=$report.stream
            $f=$report.final
            if ($s.status -ne 'passed' -or $f.status -ne 'passed' -or $lab.Name -ne $s.experiment) { continue }
            [ordered]@{
                id=$s.experiment; started=$s.started; target=$s.config.rate
                rate=$s.producer_per_s; uniqueRate=$s.all.unique_per_s
                p95=$s.all.latency_ms.p95; lag=$s.peak_committed_lag; recovery=$s.recovery_s; drain=$s.drain_s
                published=$s.acknowledged; rejected=$s.unique_rejected; repeats=$s.duplicate_outputs
                duplicateInputs=$s.duplicate_inputs; rows=$f.observations; missing=$f.missing; extra=$f.unexpected
            }
        }
    }
)
$payload=@{runs=@($runs | Sort-Object { $_.started } -Descending)} | ConvertTo-Json -Depth 5
[IO.File]::WriteAllText((Join-Path $dir.FullName 'experiments.json'),$payload,[Text.UTF8Encoding]::new($false))
Write-Output "Exported $($runs.Count) reconciled load reports."
