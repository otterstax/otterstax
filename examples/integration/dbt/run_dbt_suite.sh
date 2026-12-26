#!/usr/bin/env bash
# Live dbt suite for the dbt_otterstax package: real dbt-postgres against the quick-start stack
# (127.0.0.1:8817). Start the stack first:
#   OTTERSTAX_IMAGE=otterstax:local docker compose -f examples/quick_start/compose.yml up -d --wait
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
PROJECT="$ROOT/examples/integration/dbt/example_project"
FAILED=0
step() { echo "== $*"; }
ok() { echo "OK: $*"; }
bad() { echo "FAIL: $*"; FAILED=1; }

cd "$PROJECT"

if ! (exec 3<>/dev/tcp/127.0.0.1/8817) 2>/dev/null; then
    echo "the quick-start server is not listening on 127.0.0.1:8817" >&2
    exit 1
fi

step "venv"
uv venv .venv -p 3.12
# shellcheck disable=SC1091
source .venv/bin/activate
uv pip install -q "dbt-postgres==1.11.*" psycopg2-binary

export DBT_PROFILES_DIR="$PROJECT"

SCHEMA_BAK="$(mktemp)"
MODEL_BAK="$(mktemp)"
cp models/schema.yml "$SCHEMA_BAK"
cp models/pv_inc_append.sql "$MODEL_BAK"
restore() {
    rm -f tests/otx_negative_status.sql
    [ -f "$SCHEMA_BAK" ] && cp "$SCHEMA_BAK" models/schema.yml || true
    [ -f "$MODEL_BAK" ] && cp "$MODEL_BAK" models/pv_inc_append.sql || true
}
trap restore EXIT INT TERM

step "drop schema dbt"
python - <<'PY'
import psycopg2
c = psycopg2.connect(host="127.0.0.1", port=8817, user="dbt", password="x", dbname="local")
c.autocommit = True
with c.cursor() as cur:
    cur.execute("drop schema if exists dbt cascade")
c.close()
PY
ok "schema dropped"

step "dbt deps"
dbt deps >/tmp/dbt_deps.log 2>&1 && ok "deps" || { bad "deps"; tail -20 /tmp/dbt_deps.log || true; }

run_build() {
    local label="$1"; shift
    if dbt build "$@" >/tmp/dbt_build.log 2>&1; then
        if grep -qE "PASS=15( |$)" /tmp/dbt_build.log; then
            ok "$label (PASS=15)"
        else
            bad "$label: no PASS=15"; tail -20 /tmp/dbt_build.log || true
        fi
    else
        bad "$label"; tail -30 /tmp/dbt_build.log || true
    fi
}
step "dbt build"
run_build "build 1"
step "dbt build (again)"
run_build "build 2"

step "negative check"
cat > tests/otx_negative_status.sql <<'SQL'
select * from {{ ref('stg_orders') }} where status <> 'paid'
SQL
python - <<'PY'
from pathlib import Path
p = Path("models/schema.yml")
s = p.read_text()
s += '''
  - name: pv_inc_append
    columns:
      - { name: order_id, tests: [unique] }
'''
p.write_text(s)
PY
if dbt test -s otx_negative_status pv_inc_append >/tmp/dbt_negative.log 2>&1; then
    bad "negative check: the failing tests passed"
else
    if grep -q "FAIL 316" /tmp/dbt_negative.log && grep -q "FAIL 684" /tmp/dbt_negative.log; then
        ok "negative check (FAIL 316, FAIL 684)"
    else
        bad "negative check: expected FAIL 316 and FAIL 684"; grep -E "FAIL [0-9]+" /tmp/dbt_negative.log | tail -10 || true
    fi
fi
restore

step "reordered incremental SELECT list"
python - <<'PY'
from pathlib import Path
p = Path("models/pv_inc_append.sql")
s = p.read_text()
s = s.replace("select order_id, customer_id, amount, status", "select customer_id, order_id, amount, status")
p.write_text(s)
PY
if dbt run -s pv_inc_append >/tmp/dbt_reorder.log 2>&1; then
    misplaced="$(python - <<'PY'
import psycopg2
c = psycopg2.connect(host="127.0.0.1", port=8817, user="dbt", password="x", dbname="local")
with c.cursor() as cur:
    cur.execute("select count(*) from dbt.pv_inc_append where order_id like 'C%'")
    print(cur.fetchone()[0])
c.close()
PY
)"
    if [ "$misplaced" = "0" ]; then ok "reordered incremental inserts by name"; else bad "reordered incremental put $misplaced customer_ids in order_id"; fi
else
    bad "reordered incremental run"; tail -20 /tmp/dbt_reorder.log || true
fi
restore

step "dbt build --full-refresh"
run_build "build --full-refresh" --full-refresh

if [ "$FAILED" -ne 0 ]; then
    echo "dbt suite FAILED" >&2
    trap - EXIT INT TERM
    restore
    exit 1
fi
trap - EXIT INT TERM
restore
echo "dbt suite OK"
