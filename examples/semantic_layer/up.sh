#!/usr/bin/env bash
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
QUICK_START="$(cd "$HERE/../quick_start" && pwd)"
export OTTERSTAX_IMAGE="${OTTERSTAX_IMAGE:-otterstax:local}"

if ! docker image ls --format '{{.Repository}}:{{.Tag}}' | grep -qx "$OTTERSTAX_IMAGE"; then
    echo "missing image $OTTERSTAX_IMAGE; build it first (see the README)" >&2
    exit 1
fi

if [ "${PULL_BACKENDS:-1}" = "1" ]; then
    echo "== pull backend images =="
    COMPOSE_PROJECT_NAME=quick_start docker compose -f "$QUICK_START/compose.yml" pull --ignore-pull-failures \
        qs-postgres-shop qs-postgres-catalog qs-mariadb qs-clickhouse qs-rustfs qs-kafka qs-rustfs-init qs-kafka-init
    docker compose -f "$HERE/compose.yml" pull --ignore-pull-failures cube loader seed
fi

echo "== quick-start backends + OtterStax =="
OTTERSTAX_IMAGE="$OTTERSTAX_IMAGE" COMPOSE_PROJECT_NAME=quick_start docker compose -f "$QUICK_START/compose.yml" up -d --pull never --wait

echo "== Cube =="
docker compose -f "$HERE/compose.yml" up -d --wait cube

echo "== MariaDB order dates =="
docker compose -f "$HERE/compose.yml" run --rm seed

echo "== ClickHouse events (20M rows) =="
docker compose -f "$HERE/compose.yml" run --rm loader

# The loader may replace the events table (the persisted ClickHouse volume
# keeps an older schema between runs). Restart OtterStax so its catalog
# discovery sees the current columns before dbt runs.
COMPOSE_PROJECT_NAME=quick_start docker compose -f "$QUICK_START/compose.yml" restart qs-otterstax
OTTERSTAX_IMAGE="$OTTERSTAX_IMAGE" COMPOSE_PROJECT_NAME=quick_start docker compose -f "$QUICK_START/compose.yml" up -d --pull never --wait qs-otterstax

echo "== remove late events an interrupted run left =="
docker compose -f "$HERE/compose.yml" run --rm -e LATE_ACTION=clean late

echo "== dbt deps, reset local schema, full refresh, then incremental =="
docker compose -f "$HERE/compose.yml" run --rm dbt dbt deps
docker compose -f "$HERE/compose.yml" run --rm dbt python /dbt/reset.py
docker compose -f "$HERE/compose.yml" run --rm dbt dbt build --full-refresh
docker compose -f "$HERE/compose.yml" run --rm dbt dbt build

echo "== late events for the last loaded day and a new day, then an incremental build =="
docker compose -f "$HERE/compose.yml" run --rm late
docker compose -f "$HERE/compose.yml" run --rm dbt dbt build --select fct_daily_events

echo "== Cube vs backend oracle, with the late events =="
"$HERE/check.sh"

echo "== remove the late events, rebuild fct_daily_events, check the clean data =="
docker compose -f "$HERE/compose.yml" run --rm -e LATE_ACTION=clean late
docker compose -f "$HERE/compose.yml" run --rm dbt dbt build --select fct_daily_events --full-refresh
"$HERE/check.sh"
