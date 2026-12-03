# CLAUDE.md — examples/semantic_layer

The dbt + Cube proof of concept: three backends → OtterStax → dbt models in `local.dbt` → Cube → REST,
Playground, or an agent over MCP. User-facing description: `docs/semantic_layer.md`; the walkthrough:
`examples/semantic_layer/README.md`; dbt on OtterStax in general: `docs/dbt.md`.

## Layout

| Path | Role |
|---|---|
| `examples/semantic_layer/up.sh` | quick-start backends + OtterStax (`OTTERSTAX_IMAGE`, default `otterstax:sl`), Cube, the MariaDB date seed, the ClickHouse loader, an OtterStax restart, `dbt deps`, reset of `local.dbt`, `dbt build --full-refresh`, `dbt build`. `PULL_BACKENDS=0` skips the image pulls; ends with `examples/semantic_layer/check.sh` |
| `examples/semantic_layer/check.sh` | runs `examples/semantic_layer/dbt/check.py` in the dbt container: Cube's answers vs the backends queried directly, and the live ClickHouse aggregate in `system.query_log` |
| `examples/semantic_layer/down.sh` | stops this compose file and the quick start |
| `examples/semantic_layer/compose.yml` | `cube` (the pinned Cube image, dev mode, port 4000), `seed`, `loader`, `dbt`; joins the quick start's network |
| `examples/semantic_layer/Dockerfile.dbt` | the dbt runner: pinned `dbt-core`, `dbt-postgres`, the drivers the check script uses |
| `examples/semantic_layer/dbt/` | the dbt project `semantic_layer`: models (staging views, `int_orders_enriched`, `fct_customer_revenue`, incremental `fct_daily_events`) in `examples/semantic_layer/dbt/models/`, a seed, tests, the materialization shims, the profile, `examples/semantic_layer/dbt/reset.py` (drops and recreates `local.dbt`), `examples/semantic_layer/dbt/check.py` |
| `examples/semantic_layer/cube/model/cubes/semantic_layer.yml` | the cubes: the two marts and the live `web.analytics.events` |
| `examples/semantic_layer/mcp/cube_mcp.py` | MCP server over Cube's REST API (`list_cubes`, `query`), run with `uv run`; official MCP SDK pinned `<2` |
| `examples/semantic_layer/data/README.md` | the ClickHouse data (20M generated events) |

The dbt package itself is `examples/integration/dbt/dbt_otterstax/`, mounted read-only into the dbt container
(`examples/integration/dbt/CLAUDE.md`).

## Running

```bash
cd examples/semantic_layer
./up.sh                                                     # whole cycle, ends with check.sh
docker compose -f compose.yml run --rm dbt dbt build        # after a model change
./check.sh
./down.sh
```

Agent over MCP (Claude Code):
`claude mcp add cube-otterstax -e CUBE_URL=http://localhost:4000 -e CUBE_API_SECRET=sl-secret -- uv run <repo>/examples/semantic_layer/mcp/cube_mcp.py`.
`sl-secret` is the stack's development secret.

## Invariants — keep them when editing

- **Every number the demo shows is checked.** A new cube, measure or dimension gets a line in `examples/semantic_layer/dbt/check.py`
  that computes the same value on the backends directly. Never loosen a comparison to turn a `FAIL` into `PASS`.
- **Models use only what OtterStax runs:** no window functions beyond `row_number()` with plain keys, no
  `now()` / `current_date`, no `date_spine` / `datediff`, no `round` (cast to `numeric(p, s)` instead), no view
  body with a sub-query (make it a model). `docs/dbt.md`, "Limits".
- **Money is exact:** MariaDB's `amount` is DOUBLE; `stg_orders` casts it to `numeric(12,2)`.
- **One live cube on a backend table** (`events`) shows pushdown; the rest read the dbt marts in `local.dbt`.
- **`examples/semantic_layer/up.sh` is re-runnable:** it resets `local.dbt` every run, and the loader skips the 20M-row reload when the
  table already holds it with the expected columns. After the loader replaces the table, OtterStax is restarted
  so discovery sees the current columns.
- **The stack does not change the quick start's shared tables:** `seed` creates its own MariaDB `ops.sl_orders`
  (the columns of `ops.orders` plus `created_at`) and drops `created_at` from a volume the old seed changed.
  `loader` creates its own ClickHouse `analytics.events` (the quick start has no table of that name).
  `examples/semantic_layer/down.sh` keeps the volumes (`docker compose -f examples/quick_start/compose.yml down -v` resets them).

## Known limits

- The incremental `fct_daily_events` reprocesses the last loaded day (`delete+insert` on
  `event_date, channel, page`); older days are not rewritten without `--full-refresh`.
- Time buckets over the live ClickHouse table are pushed for day / week / month / quarter / year / hour and
  `::date`: an explicit `AT TIME ZONE 'UTC'` over a timezone-aware column always, a plain bucket over a
  session-zone timestamp only in a UTC session; another zone stays in the engine.
- Requires the `otterstax:sl` image (the semantic-layer engine branch, built locally — README "Prerequisites").

## When the server changes

A change to what a tool sees — SQL support, pushdown, catalog, types — re-runs `examples/semantic_layer/up.sh` (it ends with
`examples/semantic_layer/check.sh`). When OtterStax gains a feature a model avoids today (e.g. `round`, time-bucket pushdown), update the
model and the "Invariants" list here, `docs/dbt.md` and `docs/semantic_layer.md` in the same change.
