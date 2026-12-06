param([Parameter(Mandatory)][datetime]$From,[Parameter(Mandatory)][datetime]$To,[string]$Location='chennai')
$ErrorActionPreference='Stop'
if ($From.Date -gt $To.Date) { throw 'From must precede To' }
for ($date=$From.Date; $date -le $To.Date; $date=$date.AddDays(1)) {
    & "$PSScriptRoot/ingest.ps1" history -Location $Location -Day $date.ToString('yyyy-MM-dd')
}
