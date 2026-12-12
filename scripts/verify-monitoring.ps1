$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
$cfg = docker compose --profile '*' config --format json | ConvertFrom-Json
if ($LASTEXITCODE) { throw 'Cannot resolve monitoring configuration' }
$grafana = "http://127.0.0.1:$($cfg.services.grafana.ports[0].published)"
$prometheus = "http://127.0.0.1:$($cfg.services.prometheus.ports[0].published)"
$credentials = 'hydra-admin:' + $cfg.services.grafana.environment.GF_SECURITY_ADMIN_PASSWORD
$headers = @{Authorization='Basic ' + [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($credentials))}
$api = "http://127.0.0.1:$($cfg.services.api.ports[0].published)"

function Get-HydraSamples([string]$Expression) {
    $query = [Uri]::EscapeDataString($Expression)
    $result = Invoke-RestMethod "$prometheus/api/v1/query?query=$query" -TimeoutSec 10
    if ($result.status -ne 'success') { throw "Prometheus rejected expression $Expression" }
    $result.data.result
}

docker compose --profile '*' exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
if ($LASTEXITCODE) { throw 'Invalid Prometheus configuration' }
$components = @('api','database','flink','kafka','resources','sources')
for ($attempt=0; $attempt -lt 20; $attempt++) {
    $samples = @(Get-HydraSamples 'up{job="hydraflow"} == 1')
    $healthy = @($samples | ForEach-Object { $_.metric.component })
    $missing = @($components | Where-Object { $healthy -notcontains $_ })
    if (!$missing.Count) { break }
    Start-Sleep -Seconds 3
}
if ($missing.Count) { throw "Scrape unavailable: $($missing -join ', ')" }

$overview = Invoke-RestMethod "$api/api/v1/overview" -TimeoutSec 10
$checks = @{
    'sum(hydraflow_revisions)' = $overview.revisions
    'sum(hydraflow_revisions{origin!="synthetic"})' = $overview.real_revisions
    'hydraflow_flink_running{stream="live"}' = 1
    'hydraflow_api_ready' = 1
}
if (Test-Path '.runtime/replay-enabled') { $checks['hydraflow_flink_running{stream="replay"}'] = 1 }
foreach ($item in $checks.GetEnumerator()) {
    $values = @(Get-HydraSamples $item.Key)
    if ($values.Count -ne 1 -or [double]$values[0].value[1] -ne $item.Value) {
        throw "Metric differs from the expected value $($item.Value): $($item.Key)"
    }
}
$lag = @(Get-HydraSamples 'hydraflow_kafka_lag')
if (!$lag.Count -or @($lag | Where-Object { [double]$_.value[1] -lt 0 }).Count) { throw 'Invalid consumer lag' }
$health = Invoke-RestMethod "$grafana/api/datasources/uid/hydra-prom/health" -Headers $headers -TimeoutSec 10
if ($health.status -ne 'OK') { throw 'Grafana cannot query Prometheus' }
foreach ($uid in 'hydra-pipeline','hydra-data') {
    $dashboard = Invoke-RestMethod "$grafana/api/dashboards/uid/$uid" -Headers $headers -TimeoutSec 10
    $panels = $dashboard.dashboard.panels
    if (!$panels.Count) { throw "No panels provisioned for $uid" }
    $withSamples = 0
    foreach ($panel in $panels) {
        if ($panel.datasource.uid -ne 'hydra-prom') { throw "Incorrect datasource on $($panel.title)" }
        foreach ($target in $panel.targets) {
            $encoded = [Uri]::EscapeDataString($target.expr)
            $url = "$grafana/api/datasources/proxy/uid/hydra-prom/api/v1/query?query=$encoded"
            $result = Invoke-RestMethod $url -Headers $headers -TimeoutSec 10
            if ($result.status -ne 'success') { throw "Panel query failed: $($panel.title)" }
            if ($result.data.result.Count) { $withSamples++ }
        }
    }
    Write-Output "$uid has $($panels.Count) panels with $withSamples populated queries. $grafana$($dashboard.meta.url)"
}
Write-Output "$($healthy.Count) healthy targets, $($lag.Count) lag series and $($overview.revisions) published revisions. $prometheus"
