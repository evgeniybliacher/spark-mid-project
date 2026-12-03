#!/usr/bin/env bash

set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../common/docker-utils.sh"

handle_arguments "$0" "Display Docker Compose service status." "$@"

print_target_services "$@"

echo
echo "=== Service Status ==="

docker compose ps -a "$@"

echo
echo "=== Resource Usage ==="

container_ids=()

while IFS= read -r container_id; do
    if [[ -n "$container_id" ]]; then
        container_ids+=("$container_id")
    fi
done < <(docker compose ps --status running -q "$@")

if [[ ${#container_ids[@]} -gt 0 ]]; then
    docker stats --no-stream "${container_ids[@]}"
else
    echo "No running containers."
fi
