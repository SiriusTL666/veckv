$ErrorActionPreference = "Stop"

$serviceDir = Split-Path -Parent $PSScriptRoot
$goCmd = Get-Command go -ErrorAction SilentlyContinue
$goExe = if ($goCmd) { $goCmd.Source } else { "C:\Program Files\Go\bin\go.exe" }

if (-not (Test-Path $goExe)) {
    throw "Go executable not found. Please install Go 1.23+."
}

Push-Location $serviceDir
try {
    Write-Host "==> Running go vet ./..." -ForegroundColor Cyan
    & $goExe vet ./...
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "==> Running go test -v ./..." -ForegroundColor Cyan
    & $goExe test -v ./...
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "==> Running go build ./..." -ForegroundColor Cyan
    & $goExe build ./...
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "==> All kv-shard checks passed!" -ForegroundColor Green
} finally {
    Pop-Location
}
