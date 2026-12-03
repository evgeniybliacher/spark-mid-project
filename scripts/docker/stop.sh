#!/usr/bin/env bash

set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../common/docker-utils.sh"

handle_arguments "$0" "Stop Docker Compose services." "$@"

print_target_services "$@"

echo "Stopping services..."

docker compose stop "$@"

echo
echo "Service status:"

docker compose ps -a "$@"
