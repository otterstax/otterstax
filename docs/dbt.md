# dbt on OtterStax

dbt models data from MySQL / MariaDB, PostgreSQL and ClickHouse **inside OtterStax**: a model can read
sources on several backends in one `SELECT`, and its result lands in OtterStax's own `local` tables. dbt
connects with the stock `dbt-postgres` adapter over the PostgreSQL wire (8817) and the `dbt_otterstax` macro
package, which replaces the few dbt-postgres statements the engine does not run. The adapter type stays
`postgres`, so every tool that accepts a dbt-postgres profile accepts this one.

Runnable examples:

- `examples/integration/dbt/example_project/` — the package's own test project
  (`examples/integration/dbt/run_dbt_suite.sh`);
- `examples/semantic_layer/` — the dbt + Cube proof of concept: a dbt project over three backends with Cube on
  top ([semantic_layer.md](semantic_layer.md)).

## Setup

The profile — the database is the session's place; `local` reaches every connection:

```yaml
my_project:
  target: otx
  outputs:
    otx:
      type: postgres
      host: otterstax-host
      port: 8817
      user: dbt            # no authentication on the wire today: any name
      password: dbt
      dbname: local
      schema: dbt          # models land in local.dbt
      threads: 1
```

The package and the dispatch order (the project's packages file and project settings):

```yaml
packages:
  - local: path/to/examples/integration/dbt/dbt_otterstax

dispatch:
  - macro_namespace: dbt
    search_order: ['my_project', 'dbt_otterstax', 'dbt']
```

dbt ≥ 1.8 ignores a package's override of a built-in materialization, so the project re-declares
`view`, `table` and `incremental` in a macro file of its own — copy
`examples/integration/dbt/example_project/macros/materialization_shims.sql`.

## Sources

A source's `database` is a connection alias and its `schema` a namespace of that backend (a PostgreSQL schema,
a MySQL / ClickHouse database):

```yaml
sources:
  - name: sales
    database: sales        # MariaDB connection
    schema: ops
    tables: [{ name: orders }]
  - name: shop
    database: pgshop       # PostgreSQL connection
    schema: shop
    tables: [{ name: customers }]
```

`{{ source('sales', 'orders') }}` renders `sales.ops.orders`. A model that joins `sales` and `shop` is one
federated query.

## What works

| dbt feature | How it runs on OtterStax |
|---|---|
| connect, relation cache | `information_schema.tables` |
| `view` (and re-runs) | `CREATE OR REPLACE VIEW` |
| `table` (including joins across backends) | drop + `CREATE TABLE` + `INSERT … SELECT` in one transaction |
| `incremental` `append` / `delete+insert` | `INSERT`; `DELETE … USING` then `INSERT` |
| `incremental` `merge` | delete+insert on the `unique_key` (`merge_update_columns` / `merge_exclude_columns` refused) |
| `dbt seed` | `INSERT`; a reload deletes first |
| `dbt test` — `not_null`, `unique`, `relationships` (also across backends), singular tests | the stock test SQL |
| `||`, `concat`, `md5` in models (e.g. surrogate keys) | engine functions, pushed per backend dialect |

## Limits

- **Engine statements not available:** `CREATE TABLE AS`, `ALTER … RENAME`, `MERGE`, `TRUNCATE`, `COMMENT ON`,
  and a view body containing a sub-query. The package works around the first four; for the last, materialize the
  sub-query as its own model.
- **Not available in models:** window functions other than `row_number()` with plain column keys, ordered
  aggregates (`percentile_cont … WITHIN GROUP`), `now()` / `current_date`, `round` / `ceil` / `floor`,
  `date - date` as an integer (dbt's `datediff` / `date_spine`), `generate_series` with a column alias.
- **Not tested:** snapshots, `dbt docs generate`, `persist_docs`, unit tests, microbatch, MetricFlow.
- `on_schema_change` must be `ignore` (the default); a new column needs `--full-refresh`.
- Remote tables: models write to `local`. Writing a model into a backend connection is a remote `CREATE TABLE`,
  which runs only in autocommit and takes no keys or defaults.
- A pushed expression runs with the backend's semantics (division by zero: MySQL NULL, PostgreSQL an error,
  ClickHouse `inf`); result types are always OtterStax's.

## Performance

A model's `GROUP BY` / filters over one backend are pushed to that backend as one statement. A time bucket
(`date_trunc`, `::date`) is not pushed yet: a model grouping a large remote table by day reads the rows through
OtterStax — correct, but slow on tens of millions of rows. An incremental model limits that to the new rows.
