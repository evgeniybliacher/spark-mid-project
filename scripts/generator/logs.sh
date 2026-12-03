#!/usr/bin/env bash

set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

if [[ ! -f "$LOG_FILE" ]]; then
    echo "[ERROR] Log file does not exist"
    exit 1
fi

case "${1:-}" in
    -f|--follow)
        tail -n 30 -f "$LOG_FILE"
        ;;
    "")
        tail -n 30 "$LOG_FILE"
        ;;
    *)
        echo "Usage: $0 [--follow]"
        exit 1
        ;;
esac
