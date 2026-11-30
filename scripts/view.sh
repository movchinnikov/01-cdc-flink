#!/usr/bin/env bash
# Send watch / skip events for N posts of a category (taken from the user's feed, topped up from the catalog).
# "watch" = watched to the end, "skip" = scrolled past. Flink looks at the last 5 minutes.
# Usage: view.sh <user> <watch|skip> <category> [count=1]     e.g.  view.sh alice skip sport 3
set -euo pipefail
exec python3 "$(dirname "$0")/view.py" "${GATEWAY:-http://localhost:8080}" "${POSTS:-http://localhost:8093}" "$@"
