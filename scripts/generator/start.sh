#!/usr/bin/env bash

set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

cd "$PROJECT_ROOT"

if is_running; then
    echo "[INFO] DataGenerator is already running"
    echo "[INFO] PID: $(get_pid)"
    exit 0
fi

remove_pid_file

if ! command -v uv >/dev/null 2>&1; then
    echo "[ERROR] uv is not installed"
    exit 1
fi

uv sync

echo "[INFO] Starting DataGenerator"

nohup "$PROJECT_ROOT/.venv/bin/python" \
    -u -m "$MODULE" \
    >> "$LOG_FILE" 2>&1 < /dev/null &

pid=$!

echo "$pid" > "$PID_FILE"

sleep 2

if ! is_running; then
    echo "[ERROR] DataGenerator failed to start"
    remove_pid_file
    tail -n 30 "$LOG_FILE"
    exit 1
fi

echo "[SUCCESS] DataGenerator process started"
echo "[INFO] PID: $pid"
echo "[INFO] Logs: $LOG_FILE"
