#!/usr/bin/env bash

set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

if is_running; then
    pid="$(get_pid)"

    echo "[STATUS] DataGenerator is RUNNING"
    echo "[INFO] PID: $pid"

    ps -p "$pid" \
        -o pid,etime,%cpu,%mem,command

    exit 0
fi

echo "[STATUS] DataGenerator is STOPPED"

remove_pid_file

exit 1
