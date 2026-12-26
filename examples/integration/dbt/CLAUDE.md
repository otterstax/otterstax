# CLAUDE.md — examples/integration/dbt

dbt on OtterStax with the stock `dbt-postgres` adapter and the `dbt_otterstax` macro package. User-facing guide:
`docs/dbt.md`; package README: `examples/integration/dbt/dbt_otterstax/README.md`. The dbt + Cube proof of concept
uses this package too (`examples/semantic_layer/CLAUDE.md`).

## Layout

| Path | Role |
|---|---|
| `examples/integration/dbt/dbt_otterstax/` | the package. `examples/integration/dbt/dbt_otterstax/macros/otterstax_overrides.sql`: the relation cache from `information_schema.tables` (`postgres__list_relations_without_caching`, `postgres__get_relations`), `postgres__create_table_as` (drop + `CREATE TABLE` + `INSERT … SELECT`), delete+insert and merge-as-delete+insert, `postgres__truncate_relation` as `DELETE`. `examples/integration/dbt/dbt_otterstax/macros/materializations.sql`: the `view` (`CREATE OR REPLACE VIEW`) and `table` materializations. `examples/integration/dbt/dbt_otterstax/macros/incremental.sql`: the `incremental` materialization (insert by column name) |
| `examples/integration/dbt/example_project/` | the package's test project: `examples/integration/dbt/example_project/packages.yml`, the dispatch order in `examples/integration/dbt/example_project/dbt_project.yml`, `examples/integration/dbt/example_project/macros/materialization_shims.sql`, models over the quick start (`stg_orders`, `revenue_by_country`, three incremental strategies), seeds, tests |
| `examples/integration/dbt/run_dbt_suite.sh` | the live suite: uv venv (Python 3.12, `dbt-postgres` 1.11), drop schema `dbt`, `dbt deps`, `dbt build` twice, a negative check (two deliberately broken tests must fail), a reordered incremental SELECT list, `dbt build --full-refresh` |
| `tests/test_dbt_sql_shapes.py` | server-side pins of the statements the package emits and of the engine gaps it works around; in the integration suite |

## Why each override exists

Stock dbt-postgres fails on OtterStax before the first model:

| dbt-postgres does | The engine | The package does |
|---|---|---|
| reads `pg_tables` / `pg_views` with its own query shape for the relation cache | answers `information_schema.tables` on every place | reads `information_schema.tables` |
| `CREATE TABLE … AS SELECT` | no `CREATE TABLE AS` | drop + `CREATE TABLE` + `INSERT … SELECT` in one transaction |
| swaps a rebuilt relation in with `ALTER … RENAME` | no `RENAME` | `CREATE OR REPLACE VIEW`; drop + create for a table |
| incremental `merge` with `MERGE` | no `MERGE` | delete+insert on the `unique_key` |
| seed reload with `TRUNCATE` | no `TRUNCATE` | `DELETE` |

dbt ≥ 1.8 ignores a package's override of a built-in materialization
(`require_explicit_package_overrides_for_builtin_materializations`), so a project re-declares `view`, `table` and
`incremental` in a macro file of its own (`examples/integration/dbt/example_project/macros/materialization_shims.sql`), each returning the package's macro.

`||`, `concat`, `md5` and a comparison over an aggregate (dbt's test wrapper `count(*) != 0`) run on the engine
now: the package no longer wraps tests.

## Running

```bash
OTTERSTAX_IMAGE=otterstax:local docker compose -f examples/quick_start/compose.yml up -d --wait
./examples/integration/dbt/run_dbt_suite.sh
```

The suite needs the quick-start stack and network access for `uv`; it is not in the Docker test image.

## Invariants — keep them when editing

- **The adapter type stays `postgres`.** Tools that read a dbt profile (MetricFlow, Cube's dbt integration) accept
  only known adapter types.
- **An override exists only for a statement the engine refuses.** When the engine gains it (`CREATE TABLE AS`,
  `RENAME`, `MERGE`, `TRUNCATE`), the pin in `tests/test_dbt_sql_shapes.py` flips from the refusal to a value check,
  and the override is removed in the same change.
- **The negative check stays.** A broken test must fail the build; never weaken it to get green.
- **The quick start's seed tables stay read-only** for this suite: it writes only schema `dbt` in `local`.

## When the server changes

A change to what dbt sends or receives — catalog relations, DDL, transactions, functions used in models — re-runs
`examples/integration/dbt/run_dbt_suite.sh` and the semantic-layer stack (`examples/semantic_layer/up.sh`), and updates `docs/dbt.md`, the
package README and `examples/integration/CLAUDE.md`'s pointer if the support changes.
