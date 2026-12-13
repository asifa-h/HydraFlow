$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
if (!(Test-Path .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
$lines=Get-Content .env
foreach ($key in @('HYDRA_MINIO_PASSWORD','HYDRA_STORE_SECRET','HYDRA_DB_PASSWORD','HYDRA_WRITER_PASSWORD','HYDRA_READER_PASSWORD','HYDRA_REPLAY_PASSWORD','HYDRA_OPERATOR_TOKEN','HYDRA_GRAFANA_PASSWORD','HYDRA_REGISTRY_PASSWORD','HYDRA_CDC_PASSWORD','HYDRA_PROJECTION_PASSWORD','HYDRA_LINEAGE_PASSWORD','HYDRA_QUALITY_PASSWORD')) {
    if (!($lines -match "^$key=.+$")) {
        if ($lines -match "^$key=") { throw "Set the empty $key entry in .env or remove it before initializing." }
        $bytes=New-Object byte[] 32
        $generator=[Security.Cryptography.RandomNumberGenerator]::Create()
        try { $generator.GetBytes($bytes) } finally { $generator.Dispose() }
        Add-Content -LiteralPath .env -Value ($key+'='+[BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant())
    }
}
Write-Output 'Project-local credentials initialized.'
