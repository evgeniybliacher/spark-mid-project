#!/usr/bin/env bash

set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../common/docker-utils.sh"

handle_arguments "$0" "Start Docker Compose services." "$@"

print_target_services "$@"

echo "Starting services..."

docker compose up -d "$@"

echo
echo "Service status:"

docker compose ps -a "$@"
