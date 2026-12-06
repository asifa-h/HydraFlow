$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$version = '3.9.11'
$target = ".tools/apache-maven-$version/bin/mvn.cmd"
if (!(Test-Path -LiteralPath $target)) {
    [void][IO.Directory]::CreateDirectory((Join-Path $PWD '.tools'))
    $archive = ".tools/apache-maven-$version-bin.zip"
    $url = "https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/$version/apache-maven-$version-bin.zip"
    curl.exe --fail --silent --show-error --retry 2 -o $archive $url
    if ($LASTEXITCODE) { throw 'Maven download failed' }
    $expected = curl.exe --fail --silent --show-error "$url.sha512"
    if ($LASTEXITCODE -or (Get-FileHash -Algorithm SHA512 $archive).Hash -ne $expected.Trim()) { throw 'Maven checksum mismatch' }
    Expand-Archive -LiteralPath $archive -DestinationPath .tools -Force
}
& $target --version
if ($LASTEXITCODE) { throw 'Maven requires a working JDK' }
