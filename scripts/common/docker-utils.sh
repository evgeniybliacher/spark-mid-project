#!/usr/bin/env bash

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

cd "$PROJECT_ROOT"

check_docker() {
    if ! command -v docker >/dev/null 2>&1; then
        echo "ERROR: Docker is not installed." >&2
        exit 1
    fi

    if ! docker info >/dev/null 2>&1; then
        echo "ERROR: Docker daemon is not running." >&2
        exit 1
    fi

    if ! docker compose config --quiet; then
        echo "ERROR: Invalid Docker Compose configuration." >&2
        exit 1
    fi
}

list_services() {
    docker compose config --services
}

validate_services() {
    local available_services
    local service

    available_services="$(list_services)"

    for service in "$@"; do
        if ! grep -Fxq -- "$service" <<< "$available_services"; then
            echo "ERROR: Unknown service: $service" >&2
            echo
            echo "Available services:"
            echo "$available_services"
            exit 1
        fi
    done
}

show_help() {
    local script_name="$1"
    local description="$2"

    echo "Usage: $script_name [SERVICE ...]"
    echo
    echo "$description"
    echo
    echo "Options:"
    echo "  --help    Show this help"
    echo "  --list    List available services"
    echo
    echo "Without arguments, operate on all services."
}

handle_arguments() {
    local script_name="$1"
    local description="$2"

    shift 2

    case "${1:-}" in
        --help|-h)
            show_help "$script_name" "$description"
            exit 0
            ;;
        --list)
            list_services
            exit 0
            ;;
    esac

    check_docker
    validate_services "$@"
}

print_target_services() {
    if [[ $# -eq 0 ]]; then
        echo "Target: all services"
    else
        echo "Target: $*"
    fi
}
