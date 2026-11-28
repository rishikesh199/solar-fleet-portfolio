# setup_dev.ps1 - Development environment setup for Windows PowerShell
$ErrorActionPreference = "Stop"

Write-Host "Setting up development environment for Enterprise Solar Fleet Data Platform..." -ForegroundColor Cyan

# 1. Create virtual environment
if (-not (Test-Path ".venv")) {
    Write-Host "Creating Python virtual environment (.venv)..." -ForegroundColor Yellow
    py -3.11 -m venv .venv
}

# 2. Install lightweight dependencies
Write-Host "Installing lightweight test dependencies..." -ForegroundColor Yellow
.\.venv\Scripts\pip.exe install --upgrade pip
.\.venv\Scripts\pip.exe install pytest pytest-mock requests pyyaml boto3

Write-Host "Setup complete! Run '.\.venv\Scripts\Activate.ps1' to activate the environment." -ForegroundColor Green
Write-Host "Run '.\.venv\Scripts\pytest.exe tests/unit -v' to execute tests." -ForegroundColor Green
