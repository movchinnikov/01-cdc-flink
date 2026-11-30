#!/usr/bin/env bash
# Show a page of the feed through the GraphQL gateway: concrete posts (id, category, likes, title).
# Usage: feed.sh <user> [pageSize=10] [page=1] [-i]
#   feed.sh alice              first 10 posts
#   feed.sh alice 5 3          page 3 with 5 posts per page (posts 11-15)
#   feed.sh alice 5 -i         interactive: n = next page, p = previous, <number> = jump, q = quit
set -euo pipefail
exec python3 "$(dirname "$0")/feed.py" "${GATEWAY:-http://localhost:8080}" "$@"
