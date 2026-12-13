$ErrorActionPreference='Stop'
. "$PSScriptRoot/project.ps1"
& .\scripts\init-local.ps1
docker compose --profile '*' run -T --no-deps --rm quality-init
if ($LASTEXITCODE) { throw 'Quality initialization failed' }
docker compose --profile '*' up -d --no-deps --build --wait quality
if ($LASTEXITCODE) { throw 'Quality runner unavailable' }
docker compose --profile '*' exec -T api python -c "import json, urllib.request as u; run=json.load(u.urlopen('http://localhost:8000/api/v1/overview'))['latest_batch']['id']; result=json.load(u.urlopen(u.Request('http://quality:8091/validate', data=json.dumps({'run_id':run}).encode()),timeout=100)); print(run, result['status'], result['rows'], len(result['checks']), result['older_or_future'], [c for c in result['checks'] if not c['passed']]); assert result['status']!='failed'"
if ($LASTEXITCODE) {throw 'Check the quality report and service logs'}
