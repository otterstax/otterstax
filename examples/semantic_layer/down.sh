#!/usr/bin/env bash
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
QUICK_START="$(cd "$HERE/../quick_start" && pwd)"

docker compose -f "$HERE/compose.yml" down --remove-orphans
COMPOSE_PROJECT_NAME=quick_start docker compose -f "$QUICK_START/compose.yml" down --remove-orphans
