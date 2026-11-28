#!/usr/bin/env bash
# ==============================================================================
# Run automated tests inside official AWS Glue 4.0 Docker container
# ==============================================================================
set -euo pipefail

echo "======================================================================"
echo "Starting Enterprise Solar Fleet Data Platform - Glue 4.0 Docker Tests"
echo "======================================================================"

if ! command -v docker &> /dev/null; then
    echo "ERROR: Docker CLI is not installed or not in PATH."
    exit 1
fi

echo "Building and running tests via docker compose..."
docker compose run --rm test-runner
echo "Docker test execution completed successfully."
