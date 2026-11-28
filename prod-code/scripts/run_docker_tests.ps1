<#
.SYNOPSIS
    Runs automated tests inside official AWS Glue 4.0 Docker container on Windows.
#>
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "Starting Enterprise Solar Fleet Data Platform - Glue 4.0 Docker Tests" -ForegroundColor Cyan
Write-Host "======================================================================" -ForegroundColor Cyan

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Error "Docker CLI is not installed or Docker Desktop is not running in PATH."
    exit 1
}

Write-Host "Building and executing tests via docker compose..." -ForegroundColor Yellow
docker compose run --rm test-runner

if ($LASTEXITCODE -eq 0) {
    Write-Host "Docker test execution completed successfully (All tests passed)." -ForegroundColor Green
} else {
    Write-Error "Docker test execution failed with exit code $LASTEXITCODE."
    exit $LASTEXITCODE
}
