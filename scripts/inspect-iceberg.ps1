param([switch]$CompactSilver, [ValidateRange(30,365)][int]$RetentionDays=90)
$ErrorActionPreference='Stop'
. "$PSScriptRoot/project.ps1"
$flags=@('--retention-days',$RetentionDays)
if ($CompactSilver) { $flags+='--compact-silver' }
$jars=docker compose --profile '*' exec -T batch python3 -c "import glob; print(','.join(sorted(glob.glob('/hydra-jars/*.jar'))))"
if ($LASTEXITCODE -or !$jars) {throw 'Start the batch service first'}
docker compose --profile '*' exec -T batch /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 640m --conf spark.ui.enabled=false --jars $jars /hydra/maintenance.py @flags
if ($LASTEXITCODE) {throw 'Maintenance verification failed'}
