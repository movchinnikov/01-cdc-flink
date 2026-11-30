#!/usr/bin/env bash
# Send the SAME event for one post several times: shows how Flink filters duplicates.
# Usage: event.sh <user> <like|watch|skip> <post-id> [times=3]
set -euo pipefail
exec python3 "$(dirname "$0")/event.py" "${GATEWAY:-http://localhost:8080}" "$@"
