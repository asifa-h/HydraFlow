$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
. "$PSScriptRoot/project.ps1"
$id=[guid]::NewGuid().ToString()
docker compose --profile '*' exec -T batch python3 -c "import json,urllib.request; req=urllib.request.Request('http://127.0.0.1:8090/materialize',data=json.dumps({'run_id':'$id'}).encode(),headers={'Content-Type':'application/json'}); print(urllib.request.urlopen(req,timeout=930).read().decode())"
if ($LASTEXITCODE) { throw 'Batch failed; inspect docker compose logs batch' }
