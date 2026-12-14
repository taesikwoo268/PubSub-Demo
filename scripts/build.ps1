$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$outDir = Join-Path $root "out"
if (-not (Test-Path $outDir)) {
    New-Item -ItemType Directory -Path $outDir | Out-Null
}

$sources = Get-ChildItem -Path (Join-Path $root "src\main\java") -Recurse -Filter *.java | ForEach-Object { $_.FullName }
$cp = Join-Path $root "lib\*"

Write-Host "Dang bien dich $($sources.Count) file Java..." -ForegroundColor Cyan
& javac -encoding UTF-8 -cp $cp -d $outDir $sources
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}
Write-Host "Bien dich thanh cong -> $outDir" -ForegroundColor Green
