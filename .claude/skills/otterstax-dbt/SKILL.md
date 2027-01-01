---
name: otterstax-dbt
description: Use when writing, running or debugging dbt models against OtterStax - a federated model across MySQL, PostgreSQL and ClickHouse, a dbt-postgres profile for port 8817, or errors such as "ALTER TABLE ... RENAME TO x__dbt_backup is not implemented" or "window function OVER is not supported yet".
version: 1.0.0
---

# dbt on OtterStax

dbt connects with the stock `dbt-postgres` adapter over the PostgreSQL wire and builds models into OtterStax's own
`local` tables. The `dbt_otterstax` package replaces the statements the engine does not run. Full guide:
`docs/dbt.md`. A working project to copy from: `examples/semantic_layer/dbt/`.

## A new project needs all four

1. **Profile:** `type: postgres`, port `8817`, `dbname: local`, `schema: dbt`, `threads: 1`; any user and password.
2. **Package:** `examples/integration/dbt/dbt_otterstax` in the packages file, and the dispatch order
   `['<project>', 'dbt_otterstax', 'dbt']` for macro namespace `dbt`.
3. **Overrides:** copy `examples/integration/dbt/example_project/macros/materialization_shims.sql`. The package
   alone is not enough: dbt ignores a package's override of a built-in materialization.
4. **Sources:** `database` is the connection alias, `schema` the backend's namespace (PostgreSQL schema,
   MySQL / ClickHouse database). `source('sales', 'orders')` renders `sales.ops.orders`.

## Commands

Against the running example stack (skill `otterstax-cube` starts it), from the repository root:

```bash
docker compose -f examples/semantic_layer/compose.yml run --rm dbt dbt build
docker compose -f examples/semantic_layer/compose.yml run --rm dbt dbt build --select +fct_customer_revenue
```

A project of your own, outside the example (run `dbt deps` once before the first build; the profile's host is
`qs-otterstax`, the packages file says `local: /dbt_otterstax`):

```bash
docker run --rm --network quick_start_quickstart_net -e DBT_PROFILES_DIR=/dbt -w /dbt \
  -v /path/to/project:/dbt -v "$(pwd)/examples/integration/dbt/dbt_otterstax:/dbt_otterstax:ro" \
  semantic_layer-dbt sh -c 'dbt deps && dbt build'
```

The package's own live suite needs the quick-start stack on `127.0.0.1:8817` and `uv`. It drops schema `local.dbt`,
the schema the example stack builds into too:

```bash
OTTERSTAX_IMAGE=otterstax:local docker compose -f examples/quick_start/compose.yml up -d --wait
./examples/integration/dbt/run_dbt_suite.sh
```

## Errors

| Message | Cause and fix |
|---|---|
| `ALTER TABLE ... RENAME TO ..__dbt_backup is not implemented` | overrides file missing (step 3) |
| `window function OVER is not supported yet` | only `row_number()` with plain column keys runs, not next to `SELECT *` or `GROUP BY`; aggregate and join, or use a backend view |
| `WITHIN GROUP is not supported yet` | no `percentile_cont`; use a backend view |
| `aggregates with different ORDER BY in one SELECT` | one aggregate `ORDER BY` per `SELECT`; split into CTEs and join |
| `unrecognized function 'greatest'` (or `least`) | write a `CASE` |
| `the backend's type has no cast to the declared one` | `date - date` over a backend table (also through a CTE or a view); use the days expression below. `datediff` and `date_spine` do not work |

Whole days between two dates, on every backend:

```sql
cast((extract(epoch from date '2026-12-31') - extract(epoch from min(created_at)::date)) / 86400 as integer)
```

`extract(day from (a - b))` is not a substitute: it fails over a PostgreSQL table.

A ratio of money and a count is cut to the money's decimals (280.74 for 280.74062): write `1e0 * sum(revenue) / sum(orders)`
(`1.0` is a DECIMAL and keeps only one digit more).

Also refused: `CREATE TABLE AS`, `MERGE`, `TRUNCATE`, `COMMENT ON`, `ROLLUP` / `CUBE`. `on_schema_change` must stay `ignore`: after
adding a column, run `--full-refresh`. Snapshots, `dbt docs generate` and unit tests are not tested.

## Checking pushdown

Run `EXPLAIN <compiled select>` over the wire (skill `otterstax-sql`). Lines marked `[pushed down to <alias>]` run on
the backend, with the exact SQL under `Remote SQL`.
