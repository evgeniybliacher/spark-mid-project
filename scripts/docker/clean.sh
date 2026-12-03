#!/usr/bin/env bash

set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/../common/docker-utils.sh"

handle_arguments "$0" "Remove Docker Compose services." "$@"

print_target_services "$@"

if [[ $# -eq 0 ]]; then
    echo "WARNING: This will remove all project containers,"
    echo "networks and project-managed volumes."
else
    echo "WARNING: Selected containers will be removed."
    echo "Persistent named volumes will be preserved."
fi

echo

read -r -p "Continue? [y/N]: " answer

case "$answer" in
    y|Y|yes|YES)
        if [[ $# -eq 0 ]]; then
            docker compose down -v --remove-orphans
        else
            docker compose stop "$@"
            docker compose rm -f "$@"
        fi

        echo "Cleanup completed."
        ;;
    *)
        echo "Cleanup cancelled."
        ;;
esac
