# dbt_otterstax — a dbt package for OtterStax

dbt-postgres cannot run against OtterStax out of the box: the relation cache reads `pg_tables`,
`view` / `table` swap relations with `ALTER ... RENAME`, a seed reload runs `TRUNCATE`, and a test's
`count(*) != 0` comparison over an aggregate reaches a validator defect. This package carries the
macros that replace those behaviours with statements OtterStax runs. The adapter type stays
`postgres`, so MetricFlow and every dbt-postgres feature accept the profile.

## Install

`examples/integration/dbt/example_project/packages.yml`:

```yaml
packages:
  - local: ../dbt_otterstax          # or the published package
```

`examples/integration/dbt/example_project/dbt_project.yml`:

```yaml
dispatch:
  - macro_namespace: dbt
    search_order: ['<your_project>', 'dbt_otterstax', 'dbt']
```

dbt ≥ 1.8 ignores a package's override of a built-in materialization
(`require_explicit_package_overrides_for_builtin_materializations`), so the project re-declares the
two materializations in a shim file of its own:

```sql
{% materialization view, adapter='postgres' %}{{ return(dbt_otterstax.otterstax_view_materialization()) }}{% endmaterialization %}
{% materialization table, adapter='postgres' %}{{ return(dbt_otterstax.otterstax_table_materialization()) }}{% endmaterialization %}
```

`examples/integration/dbt/example_project/profiles.yml` connects to the PostgreSQL wire with `dbname: local` (the session's place); a source's
`database` is a connection alias and its `schema` a namespace:

```yaml
sources:
  - name: sales
    database: sales
    schema: ops
    tables: [{ name: orders }]
```

## What the package makes work

| dbt feature | How |
|---|---|
| connect, relation cache | `information_schema.tables` |
| `view` (and re-run) | `CREATE OR REPLACE VIEW` |
| `table` (incl. cross-backend joins) | drop + `CREATE TABLE` + `INSERT … SELECT` in one transaction |
| `incremental` `append` / `delete+insert` | `INSERT`; `DELETE … USING` then `INSERT` |
| `incremental` `merge` | delete+insert on the `unique_key` (`merge_update_columns` / `merge_exclude_columns` refused) |
| `dbt test` | the `CASE WHEN` test wrapper |
| `dbt seed` (first load / reload) | `INSERT` / `DELETE` |

Verified live on the quick-start stack: `dbt build` 15/15, twice from a clean schema, and
`--full-refresh` 15/15.

## Limits (engine gaps, not the package)

- `CREATE TABLE AS`, `ALTER … RENAME`, `MERGE`, `TRUNCATE`, `COMMENT ON`, `||` / `concat` / `md5`
  (surrogate keys, snapshots), and a `view` body containing a sub-query are refused by the engine.
  The package works around the first four; the others need the upstream engine work (SL-18).
- `dbt docs generate` needs `pg_description` and a cross-database catalog OtterStax does not have.
- Use `table` / `view` / `incremental` and `dbt test`; do not enable `persist_docs`.
- `on_schema_change` must be `ignore` (the default) in Stage 1; another value is refused at compile time
  (dbt's temp-table path cannot see the target's schema). A column the model drops fails loudly on the
  backend; a new one is not written — use `--full-refresh`.
