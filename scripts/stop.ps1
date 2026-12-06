Set-Location (Join-Path $PSScriptRoot '..')
docker compose -p hydraflow --profile '*' stop
exit $LASTEXITCODE
