# OtterStax for semantic layers

A semantic layer — Cube, dbt / MetricFlow, Metabase, Superset — reads and writes the tables of
existing MySQL / MariaDB, PostgreSQL and ClickHouse databases. OtterStax is one SQL endpoint over
those databases: the tool connects to OtterStax instead of to each backend, and reaches every
configured connection from one session over the PostgreSQL wire (8817) or the MySQL wire (8816).
It discovers the tables a session's *place* names through `information_schema`, and a filtered
metric — `SUM(CASE … )`, `FILTER (WHERE …)` — is pushed to the backend as one aggregate statement.

A `CASE` whose `THEN` / `ELSE` arms are different type families is refused (`CASE branches have different type families`),
not pushed: MariaDB coerced `THEN 'big' ELSE 1` to `0`, where PostgreSQL errors. An untyped literal PostgreSQL could convert
(`THEN '5' ELSE 1`) is refused as a known limit.

## Proof of concept: dbt + Cube

`examples/semantic_layer/` is a packaged stack that runs the whole path on one machine:

```text
MariaDB    sales.ops.orders        ┐
PostgreSQL pgshop.shop.customers   ├─ OtterStax ── dbt models in local.dbt ── Cube ── REST / Playground / an agent (MCP)
ClickHouse web.analytics.events    ┘     aggregates pushed to the backends
```

- **dbt** ([dbt.md](dbt.md)) models the three backends inside OtterStax: staging views per backend, a view
  joining orders (MariaDB) with customers (PostgreSQL), a mart table, and an incremental model over 20 million
  ClickHouse events.
- **Cube** defines measures and dimensions on the dbt marts, plus one cube read live from ClickHouse: its
  aggregate runs in ClickHouse, visible in ClickHouse's `system.query_log`.
- **An AI agent** asks Cube questions through a small MCP server, `examples/semantic_layer/mcp/cube_mcp.py`
  (tools `list_cubes` and `query`).
- `examples/semantic_layer/check.sh` compares Cube's answers with the same numbers computed on the backends directly.

```bash
cd examples/semantic_layer
./up.sh        # backends + OtterStax + Cube, the ClickHouse events, dbt build (full refresh, then incremental), check.sh
./check.sh     # Cube vs the backends
./down.sh
```

Cube's Playground is at <http://localhost:4000>. The stack runs an OtterStax image built from this
repository (`otterstax:local`); the build steps and the walkthrough are in `examples/semantic_layer/README.md`,
and the notes for changing the stack in `examples/semantic_layer/CLAUDE.md`.

## Connecting

The database name the tool connects with is the session's *place*: `uid` (a connection's default
namespace — its configured schema on PostgreSQL, its configured database on MySQL / ClickHouse),
`uid.ns`, `local` (`local.public`) or `local.ns`. A short name (`orders`, `ops.orders`) resolves only
inside a place; a three-part name (`sales.ops.orders`) works from any place. Connection aliases are
`[a-z_][a-z0-9_]*`; `local`, `main` and `federation` are reserved. A semantic layer that also stores
models (dbt) connects with `local`.

The wire has no authentication and no TLS: run it on an internal network. The frontend accepts the
parameter SETs drivers and tools send at connect — `application_name`, `client_encoding`,
`extra_float_digits`, `idle_session_timeout`, and the tolerated `statement_timeout` / `lock_timeout` /
`idle_in_transaction_session_timeout` (kept, shown, and **not enforced**). On the MySQL wire, driver
housekeeping (`sql_mode` strict, `SQL_SELECT_LIMIT`, isolation levels, …) is accepted when the value
states what the server already does. A tool that relies on a statement timeout for protection must set
its own in the client.

## What works

The full SQL matrix is in `.claude/skills/otterstax-sql/SKILL.md`. For a semantic layer:

| Tool | Status |
|---|---|
| Cube (PostgreSQL driver) | cubes over OtterStax tables and over live backend tables; aggregates pushed down |
| dbt (stock `dbt-postgres` + the `dbt_otterstax` package) | views, tables, incremental models, seeds, tests — [dbt.md](dbt.md) |
| An AI agent through Cube | the MCP server of the proof of concept |
| Metabase | connects and runs native SQL; its schema sync needs catalog tables OtterStax does not have yet |
| MetricFlow, Superset, Grafana | not tested |

SQL a semantic layer relies on: reads, JOINs across backends, aggregates, `GROUP BY` / `HAVING`,
`DISTINCT`, `CASE` and aggregate `FILTER` pushdown, comparisons over aggregates (`count(*) > 0`),
`concat` / `||` / `md5`, `nullif`, `replace`, `LIKE` / `ILIKE` and the regex operators `~` / `!~` / `~*` / `!~*`,
CTEs and views (including views over several backends), `information_schema.tables` / `.columns` /
`.schemata` on every place, and `pg_tables` / `pg_views` / `pg_matviews`.

A filtered metric over a 1000-row ClickHouse table pulls **4 rows instead of 1000**: the backend
answers one aggregate statement returning the four channel groups, not the table's rows.

## Not supported yet

- **Window functions.** `row_number() OVER (PARTITION BY … ORDER BY …)` runs in OtterStax with plain column
  keys; it is refused next to `SELECT *`, an aggregate, a computed key, a frame clause or `FILTER`. Every other
  window function (`rank()`, `sum(x) OVER (…)`) and a `WINDOW` clause are refused. A cumulative metric
  needs a backend view that computes it (query the view through OtterStax) or a window-free rewrite.
- **Ordered aggregates.** `percentile_cont(…) WITHIN GROUP (ORDER BY …)` is refused: a percentile metric needs
  a backend view. An `ORDER BY` inside an aggregate (`string_agg(x, ',' ORDER BY y)`) runs, with one ordering
  per `SELECT`; `array_agg(x ORDER BY y)` over a PostgreSQL table fails.
- **Functions:** `greatest` / `least`. `date - date` answers an interval, not a number of days, and over a
  backend table the statement fails (`the backend's type has no cast to the declared one`).
- **Grouping:** `ROLLUP` / `CUBE` / `GROUPING SETS`.
- **Tables from queries:** `CREATE TABLE AS` (Cube pre-aggregations).
- **Keys:** primary / foreign keys of backend tables are not visible (`pg_constraint` is empty).
- **Time buckets** (`date_trunc`, `::date`) are pushed for day / week / month / quarter / year / hour on a single
  backend table when the session's time zone is UTC. Outside UTC, only Cube's form, an explicit
  `AT TIME ZONE 'UTC'` over a timezone-aware column, is pushed, and only to PostgreSQL and MySQL. A bucket of a
  DATE column, any other zone, and minute / second stay in OtterStax. A sort by position (`ORDER BY 1`) on
  MySQL also stays in OtterStax, because MySQL places NULLs differently.

## Limits

- **One written backend per transaction.** Reads in a block may span backends; the second write in
  one block is refused. Each backend's pool holds up to `max_size` (default 4) connections, and a block
  holds one of them to its end; more open blocks wait up to 60 s.
- **No reflection of the backends.** The backends own their schemas; a tool's own tables
  (migrations, users, sessions) belong in an ordinary database beside OtterStax. A remote
  `CREATE TABLE` takes no keys, defaults or `serial`, and only runs in autocommit.
- **UTC.** Pushed expressions that depend on a time zone run on the backend in UTC; run tool sessions
  in UTC.
- **A new data source** is a `config.yaml` edit and a restart; there is no runtime add/remove API.
- **Not yet:** `statement_timeout` enforcement, pooler resets
  other than `RESET ALL` / `DEALLOCATE ALL`, row-level security, TLS, authentication.
