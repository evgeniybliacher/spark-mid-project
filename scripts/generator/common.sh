#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

RUNTIME_DIR="$PROJECT_ROOT/runtime/generator"

PID_FILE="$RUNTIME_DIR/generator.pid"
LOG_FILE="$RUNTIME_DIR/generator.log"

MODULE="apps.generator.data_generator"

mkdir -p "$RUNTIME_DIR"

get_pid() {
    if [[ -f "$PID_FILE" ]]; then
        cat "$PID_FILE"
    fi
}

is_running() {
    local pid

    pid="$(get_pid)"

    [[ "$pid" =~ ^[0-9]+$ ]] || return 1

    kill -0 "$pid" 2>/dev/null || return 1

    local command

    command="$(ps -p "$pid" -o command= 2>/dev/null)" \
        || return 1

    [[ "$command" == *"$MODULE"* ]]
}

remove_pid_file() {
    rm -f "$PID_FILE"
}
