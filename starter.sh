#!/bin/bash
set -e

cd -- "$(dirname -- "$0")"


if [[ $# -ne 2 || ! $2 =~ ^[0-9]{1,5}$ ]] ||
   (( 10#$2 < 1 || 10#$2 > 65535 )); then
    echo "Використання: bash starter.sh {broker|A|B|C} <порт (1–65535)>" >&2
    exit 2
fi


PORT=PORT=$((10#$2))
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
