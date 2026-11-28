#!/bin/bash
# setup_dev.sh - Development environment setup

set -e

echo "Setting up development environment for Enterprise Solar Fleet Data Platform..."

# 1. Check prerequisites
command -v python3 >/dev/null 2>&1 || { echo >&2 "Python 3 is required but not installed. Aborting."; exit 1; }

# 2. Create virtual environment
echo "Creating Python virtual environment..."
python3 -m venv .venv
source .venv/bin/activate || source .venv/Scripts/activate

# 3. Install lightweight test dependencies
echo "Installing Python dependencies..."
pip install --upgrade pip
if [ -f "requirements.txt" ]; then
    pip install pytest pytest-mock requests pyyaml boto3
fi

echo "Setup complete! Run 'source .venv/bin/activate' to start developing."
