param([ValidateSet('weather','flood','usgs')][string]$Source='weather',[string]$Location='chennai',[switch]$Once)
$ErrorActionPreference='Stop'
$seconds=@{weather=21600;flood=86400;usgs=900}[$Source]
do {
    try { & "$PSScriptRoot/ingest.ps1" $Source -Location $Location }
    catch { Write-Error -ErrorRecord $_ -ErrorAction Continue; if ($Once) { throw } }
    if (!$Once) { Start-Sleep -Seconds $seconds }
} until ($Once)
