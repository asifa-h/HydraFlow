[CmdletBinding(DefaultParameterSetName='File')]
param([Parameter(Mandatory,ParameterSetName='File')][ValidatePattern('^3B-HHR[.]MS[.]MRG[.]3IMERG[.]\d{8}-S\d{6}-E\d{6}[.]\d{4}[.]V07B[.]HDF5$')][string]$File,
      [Parameter(Mandatory,ParameterSetName='Download')][switch]$Download,
      [Parameter(Mandatory,ParameterSetName='Fixture')][switch]$Fixture)
$ErrorActionPreference='Stop'
. "$PSScriptRoot/project.ps1"
docker compose --profile '*' build imerg
if ($LASTEXITCODE) { throw 'Satellite build failed' }
if ($Fixture) {
    $folder=Join-Path $PWD '.runtime/imerg-test'
    [void][IO.Directory]::CreateDirectory($folder)
    docker run --network none --rm --memory=420m -v "${PWD}/satellite:/satellite:ro" -v "${folder}:/fixture" --entrypoint python hydraflow-satellite:0.1.0 fixture.py
    if ($LASTEXITCODE) { throw 'Synthetic parsing check failed' }
    docker run --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 --rm --memory=1600m -v "${PWD}/batch:/hydra:ro" -v "${PWD}/.tools/spark-jars:/jars:ro" -v "${folder}:/fixture:ro" --entrypoint /opt/spark/bin/spark-submit apache/spark:3.5.7-scala2.12-java17-python3-ubuntu --master 'local[2]' --driver-memory 640m --conf spark.ui.enabled=false --jars /jars/iceberg-spark-runtime-3.5_2.12-1.8.1.jar /hydra/satellite.py fixture
    if ($LASTEXITCODE) { throw 'Isolated Iceberg fixture failed' }
    return
}
if ($Download) {
    if (!$env:EARTHDATA_TOKEN) {throw 'Export EARTHDATA_TOKEN in the current process first'}
    $key=docker compose --profile '*' run -T --rm --no-deps -e EARTHDATA_TOKEN imerg --download
} else {
    $key=docker compose --profile '*' run -T --rm --no-deps imerg --file $File
}
if ($LASTEXITCODE -or $key -notmatch '^[a-f0-9]{64}$') { throw 'Satellite parsing failed' }
$jars=docker compose --profile '*' exec -T batch python3 -c "import glob; print(','.join(sorted(glob.glob('/hydra-jars/*.jar'))))"
if ($LASTEXITCODE) {throw 'Start batch first'}
docker compose --profile '*' exec -T batch /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 640m --conf spark.ui.enabled=false --jars $jars /hydra/satellite.py $key
if ($LASTEXITCODE) {throw 'Satellite publication failed'}
