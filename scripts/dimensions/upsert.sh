#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

cd "$PROJECT_ROOT"

if ! command -v uv >/dev/null 2>&1; then
    echo "[ERROR] uv is not installed"
    exit 1
fi

run_job() {
    local name="$1"
    local module="$2"

    echo ""
    echo "========================================"
    echo "[START] $name"
    echo "========================================"

    uv run python -m "$module"

    echo "[SUCCESS] $name"
}

START_TIME=$SECONDS

echo "[INFO] Starting dimension data generation"

run_job "Car Models" "apps.dimensions.model_creation"
run_job "Car Colors" "apps.dimensions.color_creation"
run_job "Cars" "apps.dimensions.cars_generator"

echo ""
echo "========================================"
echo "[SUCCESS] All dimensions generated"
echo "[INFO] Execution time: $((SECONDS - START_TIME)) seconds"
echo "========================================"
