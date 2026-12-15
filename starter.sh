#!/bin/bash
set -e

cd -- "$(dirname -- "$0")"

PORT=50708
RUN_DIR="run/demo-$PORT"

case "${1:-}" in
    broker)
        make -C linux_project
        mkdir -p "$RUN_DIR"
        exec ./linux_project/bin/broker --port "$PORT" --dir "$RUN_DIR"
        ;;
    A|B|C)
        exec ./linux_project/bin/client --port "$PORT" --id "$1" --dir "$RUN_DIR"
        ;;
    *)
        echo "Використання: bash starter.sh {broker|A|B|C}" >&2
        exit 2
        ;;
esac
