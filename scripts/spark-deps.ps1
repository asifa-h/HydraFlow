$ErrorActionPreference='Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$folder=Join-Path $PWD '.tools/spark-jars'
[void][IO.Directory]::CreateDirectory($folder)
$artifacts=@(
    'org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar',
    'org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar',
    'com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar',
    'org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar'
)
foreach ($artifact in $artifacts) {
    $url="https://repo.maven.apache.org/maven2/$artifact"
    $path=Join-Path $folder ($artifact.Split('/')[-1])
    $expected=(curl.exe -fsS --retry 2 "$url.sha1")
    if ($LASTEXITCODE) { throw 'Could not retrieve artifact checksum' }
    if ((Test-Path $path) -and (Get-FileHash -Algorithm SHA1 $path).Hash -eq $expected.Trim()) { continue }
    curl.exe --fail --silent --show-error --retry 2 --output "$path.partial" $url
    if ($LASTEXITCODE -or (Get-FileHash -Algorithm SHA1 "$path.partial").Hash -ne $expected.Trim()) { throw "Failed verification for $artifact" }
    Move-Item -LiteralPath "$path.partial" -Destination $path -Force
}
