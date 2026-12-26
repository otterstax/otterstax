# dbt + Cube PoC

A packaged stack: the quick-start MariaDB / PostgreSQL / ClickHouse backends,
OtterStax, a pinned Cube, and a dbt runner. The data story is:

```text
MariaDB ops.sl_orders ─┐
PostgreSQL customers├─ OtterStax ─ dbt marts in local.dbt ─ Cube REST
ClickHouse events ──┘
```

## Prerequisites

The stack runs an OtterStax image built from this repository. Build it once, with
the jobs sized to Docker's memory (root `CLAUDE.md`, "Build resources"):

```bash
# from the repository root
docker build -f Dockerfile --build-arg DEPS_IMAGE="$(./scripts/deps-image.sh release)" \
  --build-arg BUILD_JOBS=5 -t otterstax:local .
```

Another image: `OTTERSTAX_IMAGE=<image> ./up.sh`.

Then the stack (the first run pulls the backend, Cube and loader images unless
`PULL_BACKENDS=0`):

```bash
cd examples/semantic_layer
./up.sh          # backends + OtterStax + Cube; seeds 20M ClickHouse rows;
                 # dbt deps, full-refresh build, then an incremental build;
                 # late events + incremental build + check; cleanup + check
./check.sh       # Cube answers vs the backend oracle
./down.sh
```

`examples/semantic_layer/up.sh` runs the quick-start compose file from `examples/quick_start` and then this
directory's compose file on the same Docker network.

## What to look at

- dbt project: `examples/semantic_layer/dbt/models/` — staging views per backend, a cross-backend
  `int_orders_enriched` view, the `fct_customer_revenue` table, and the
  incremental `fct_daily_events`.
- Cube models: `examples/semantic_layer/cube/model/cubes/semantic_layer.yml` — marts plus the live
  `web.analytics.events` cube.
- Cube playground: <http://localhost:4000> (dev mode, API secret `sl-secret`).
- Pushed aggregate: the loader creates 20M ClickHouse rows; `examples/semantic_layer/check.sh` asserts
  a `count()` over `analytics.events` appears in `system.query_log`, and that a time bucket
  (`toStartOfDay` / `toStartOfWeek` / `toStartOfMonth`) answers one row per bucket, not 20M rows.
- The MariaDB `amount` is cast to `numeric(12,2)` in `examples/semantic_layer/dbt/models/stg_orders.sql`; revenue no
  longer shows binary floating-point tails.

## Ask an agent

Register the Cube MCP server with Claude Code (run from the repository root):

```bash
claude mcp add cube-otterstax -e CUBE_URL=http://localhost:4000 -e CUBE_API_SECRET=sl-secret -- uv run "$(pwd)/examples/semantic_layer/mcp/cube_mcp.py"
```

Then use /mcp in Claude Code to confirm `cube-otterstax` is connected. The
server exposes `list_cubes()` and `query(query)`; `list_cubes()` first, then pass
its member names to `query()`. Three things to ask:

1. "List the cubes and their measures and dimensions."
2. "What was revenue by region, and which customer countries make up the
   largest share?"
3. "Compare pageviews by day and page for the live ClickHouse events cube."

The MCP server calls Cube's REST API, so it uses the same checked numbers as
`examples/semantic_layer/check.sh`.

## Checks

`examples/semantic_layer/check.sh` compares Cube totals and dimension rollups against direct queries on
MariaDB, PostgreSQL and ClickHouse: order count and revenue, revenue by customer
region / country / month, events by channel and page, every daily bucket of the
incremental `fct_daily_events`, every day / week / month bucket of the live
events cube against ClickHouse's own UTC buckets, and the pushdown in
`system.query_log`.

`examples/semantic_layer/up.sh` runs it twice. The first run is after one late event is
added on the last loaded day and one on a new day, followed by an incremental
build. The second run is after those events are removed and `fct_daily_events`
is rebuilt.

## Known limits

This is a PoC slice. No auth, no windows beyond `row_number()`, no Metabase,
and no dbt semantic-layer/MetricFlow. Time buckets are pushed to ClickHouse only
in a UTC session (Cube's default). Cube reads the local marts and
one live ClickHouse table; additional backends/features are parked.
