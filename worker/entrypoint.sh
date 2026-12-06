#!/bin/sh
set -eu
if [ "${1:-}" = "queue" ]; then
    shift
    exec python /app/worker.py "$@"
fi
exec python /app/transcode.py "$@"
