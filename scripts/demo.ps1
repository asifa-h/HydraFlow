$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
& .\scripts\init-local.ps1
& .\scripts\setup.ps1
& .\.tools\apache-maven-3.9.11\bin\mvn.cmd -B -q package
if ($LASTEXITCODE) { throw 'Java build failed' }
& .\scripts\spark-deps.ps1
Push-Location frontend
try {
    npm.cmd ci --no-audit --no-fund
    if ($LASTEXITCODE) { throw 'Frontend dependency installation failed' }
    npm.cmd run build
    if ($LASTEXITCODE) { throw 'Frontend build failed' }
} finally { Pop-Location }
& .\scripts\start.ps1
& .\scripts\start-stream.ps1
& .\scripts\ingest.ps1 weather chennai
& .\scripts\ingest.ps1 flood tiruchirappalli
& .\scripts\ingest.ps1 history chennai -Day 2015-12-01
& .\scripts\ingest.ps1 usgs USGS-02292740
& .\scripts\ingest.ps1 simulate -Count 25 -Seed 17 -Sensors 4 -FaultRate 0.4
docker compose --profile '*' up -d --build archiver postgres api batch
if ($LASTEXITCODE) { throw 'Lakehouse or serving startup failed' }
$ready=$false
for ($i=0; $i -lt 90; $i++) {
    docker compose --profile '*' exec -T archiver python -c "import boto3,sys; s=boto3.client('s3',endpoint_url='http://minio:9000'); sys.exit(0 if s.list_objects_v2(Bucket='hydraflow',Prefix='bronze/kafka/hydro.environment.validated/',MaxKeys=1)['KeyCount'] and s.list_objects_v2(Bucket='hydraflow',Prefix='bronze/manifests/')['KeyCount']>=4 else 1)"
    if (!$LASTEXITCODE) { $ready=$true; break }
    Start-Sleep -Seconds 2
}
if (!$ready) { throw 'Archive verification timed out' }
& .\scripts\run-batch.ps1
docker compose --profile '*' up -d airflow
if ($LASTEXITCODE) { throw 'Airflow startup failed' }
& .\scripts\smoke-test.ps1 -Browser
