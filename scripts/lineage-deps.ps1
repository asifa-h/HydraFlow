$ErrorActionPreference='Stop'
$folder=Join-Path $PSScriptRoot '../.tools/lineage'
[void][IO.Directory]::CreateDirectory($folder)
$jar=Join-Path $folder 'openlineage-spark_2.12-1.27.0.jar'
$sha='f9b6cd8e32da20072c4f15be607bf87d13ed5578c931fa6527be0f40e5e89636'
if ((Test-Path $jar) -and (Get-FileHash $jar).Hash -eq $sha) {return}
curl.exe -fsS --retry 2 -o "$jar.partial" 'https://repo.maven.apache.org/maven2/io/openlineage/openlineage-spark_2.12/1.27.0/openlineage-spark_2.12-1.27.0.jar'
if ($LASTEXITCODE -or (Get-FileHash "$jar.partial").Hash -ne $sha) {throw 'Spark listener checksum mismatch'}
Move-Item -LiteralPath "$jar.partial" -Destination $jar -Force
