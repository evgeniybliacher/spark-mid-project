#!/usr/bin/env bash

set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

if ! is_running; then
    echo "[INFO] DataGenerator is not running"
    remove_pid_file
    exit 0
fi

pid="$(get_pid)"

echo "[INFO] Stopping DataGenerator: PID=$pid"

kill -INT "$pid"

for ((i=0; i<30; i++)); do
    if ! is_running; then
        remove_pid_file
        echo "[SUCCESS] DataGenerator stopped"
        exit 0
    fi

    sleep 1
done

echo "[ERROR] Graceful shutdown timed out"
echo "[INFO] Check logs before forcing termination"

exit 1
