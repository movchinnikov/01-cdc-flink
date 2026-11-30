#!/usr/bin/env bash
# Starts the whole demo stack (waits for the Docker daemon first).
set -euo pipefail
cd "$(dirname "$0")"
for _ in $(seq 1 40); do docker info >/dev/null 2>&1 && break; sleep 3; done
docker compose up -d --build

