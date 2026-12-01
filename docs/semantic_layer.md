# OtterStax for semantic layers

A semantic layer — Cube, dbt / MetricFlow, Metabase, Superset — reads and writes the tables of
existing MySQL / MariaDB, PostgreSQL and ClickHouse databases. OtterStax is one SQL endpoint over
those databases: the tool connects to OtterStax instead of to each backend, and reaches every
configured connection from one session over the PostgreSQL wire (8817) or the MySQL wire (8816).
It discovers the tables a session's *place* names through `information_schema`, and a filtered
metric — `SUM(CASE … )`, `FILTER (WHERE …)` — is pushed to the backend as one aggregate statement.

## Connecting

The database name the tool connects with is the session's *place*: `uid` (a connection's default
namespace — its configured schema on PostgreSQL, its configured database on MySQL / ClickHouse),
`uid.ns`, `local` (`local.public`) or `local.ns`. A short name (`orders`, `ops.orders`) resolves only
inside a place; a three-part name (`sales.ops.orders`) works from any place. Connection aliases are
`[a-z_][a-z0-9_]*`; `local`, `main` and `federation` are reserved.

The wire has no authentication and no TLS today (Sprint 3): run it on an internal network. The
frontend accepts the parameter SETs drivers and tools send at connect — `application_name`,
`client_encoding`, `extra_float_digits`, `idle_session_timeout`, and the tolerated
`statement_timeout` / `lock_timeout` / `idle_in_transaction_session_timeout` (kept, shown, and
**not enforced**). On the MySQL wire, driver housekeeping (`sql_mode` strict, `SQL_SELECT_LIMIT`
DEFAULT, …) is accepted when the value states what the server already does. A tool that relies on a
statement timeout for protection must set its own in the client.

## What works

The full SQL matrix is in `.claude/skills/otterstax-sql/SKILL.md`. For a semantic layer, the path is:
reads, JOINs across backends, aggregates, `GROUP BY` / `HAVING`, `DISTINCT`, `CASE` and aggregate
`FILTER` pushdown, and `information_schema.tables` / `.columns` / `.schemata` on every place.

A filtered metric over a 1000-row ClickHouse table pulls **4 rows instead of 1000**: the backend
answers one aggregate statement returning the four channel groups, not the table's rows
(the evaluation's metric-rows.md).

## Not supported yet

Window functions and ordered aggregates are refused by the engine's transformer before any
pushdown: `rank()` / `row_number()` / `sum(x) OVER (…)`, a `WINDOW` clause, and
`percentile_cont(…) WITHIN GROUP (ORDER BY …)` / `sum(x ORDER BY y)` answer the exact refusals
above. A cumulative or percentile metric therefore needs one of:

- a backend view that computes it (ClickHouse views are discovered on first use; PostgreSQL / MySQL
  views can be exposed with the connection's `table:` setting), then query the view through
  OtterStax;
- a rewrite as `GROUP BY` + a self-join / window-free SQL;
- waiting for the upstream Tier A batch (single-backend `OVER` carried to one backend) or Tier B
  (an engine window operator).

CTEs run; `date_trunc` stays in the engine (session zone) and answers correctly. T08 measures which
tool features' *default* paths emit `OVER` (W3, after the T01 capture); until then the tool impact is
"likely" for time-series and percentile features.

## Limits

- **One written backend per transaction.** Reads in a block may span backends; the second write in
  one block is refused. A `pool_size` (default 4) agents stand behind each connection, and a block
  holds one; more open blocks wait up to 60 s.
- **No reflection of the backends.** The backends own their schemas; a tool's own tables
  (migrations, users, sessions) belong in an ordinary database beside OtterStax. A remote
  `CREATE TABLE` takes no keys, defaults or `serial`, and only runs in autocommit.
- **UTC.** Pushed expressions that depend on a time zone run on the backend in UTC; run tool sessions
  in UTC.
- **A new data source** is a `config.yaml` edit and a restart; there is no runtime add/remove API.
- **Not yet:** `EXPLAIN` with pushdown attribution, `statement_timeout` enforcement, pooler resets
  other than `RESET ALL` / `DEALLOCATE ALL`, row-level security, TLS, authentication.
