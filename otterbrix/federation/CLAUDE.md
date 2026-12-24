# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Role

`otterbrix/federation/` (library `otterstax_federation`) is the core of the federation on otterbrix
`1.0.0b2-rc-11` (`docs/embedding-host-api.md` in the otterbrix repo). A remote table is an ordinary row of
otterbrix's catalog in the connection's one engine database (`pg_database.datconnection`; the full form
`c.d.ns.t` — `d` the connection's configured database on PostgreSQL, `def` on MySQL / ClickHouse — while
the client writes `c.ns.t`, the engine reading a first part that is a connection as its database; every
part lower case); otterbrix resolves every
name, plans every statement and reaches the table's rows only through the eighteen messages of its
storage contract (`services/disk/storage_contract.hpp`), sent to the address the map of
`open_engine` gives the connection. OtterStax answers them with one actor per configured connection,
`alias_actor_t`, which turns each message into SQL of the connection's dialect
(`otterbrix/query_generation/`) and leases a slot from its **backend pool**, `backend_pool_t` — the
physical connections (`backend_agent_t`, one each, over `connectors/`) of every connection whose
`backend_key_t` matches, shared.

## Files

| File | What |
|------|------|
| `alias_actor.hpp/.cpp` | `alias_actor_t`: the loop (manager_disk_t's shape: `actor_mixin`, `services::loop_thread_t`, an inbox under a mutex, `co_await actor_zeta::dispatch`), the eighteen handlers plus `discover` and `end_session`, the pool checkout (`acquire` / `release`, delegated to `backend_pool_t`), the host's side (`registration_session`, `set_names_table`, `load_tables`, `stage_table` / `stage_column` / `unstage_*`), `backend_address()` (its entry of the map `open_engine` takes), `max_rows_per_write` (PostgreSQL / MySQL 1000, ClickHouse 10 000) |
| `backend_pool.hpp/.cpp` | `backend_pool_t` / `backend_key_t`: the shared physical connections of one backend — slots, transaction pins keyed by `(owner, transaction)`, the FIFO checkout waiters, `cancel_all`; allocated once at startup, then called from the actors' loop threads under one mutex |
| `backend_agent.hpp/.cpp` | `backend_agent_t`: one physical connection (agent_disk_t's shape: a `basic_actor` on the runtime's backends pool); messages `read` / `write` / `step` / `discover`, each with a `alias_actor_t*` waker, `connect` / `discover_now` (startup), `check_session` (every session it opens) / `session_refused`, `cancel`; the transaction statements of each dialect (`transaction_statement`), `mysql_update_rows_matched`, `pg_commit_rolled_back`. It names only the backend in its logs/errors; the connection actor adds the alias |
| `otterbrix/federation/alias_actor_offer.cpp` | `storage_offer`'s probe and the statement of a take (`take_sql`) |
| `otterbrix/federation/reachability.hpp` | `reachability_t`: the mark a failed connect of a backend leaves for 10 s, owned by the pool and read by its agents before they connect |
| `conform.hpp/.cpp` | `conform_to_result`: a backend's answer held to the columns otterbrix planned, by otterbrix's own explicit casts |
| `otterbrix/federation/metadata.hpp` | `federation.public.remote_names` (the host table of the backends' spelling), `fold_identifier`, `remote_table_name_t`, `generator_name`, `discovered_table_t` / `discovered_tables_t` |

## The actor

- **Loop.** `enqueue_impl` pushes the message into the inbox and wakes the loop; the loop starts each
  message's behavior and resumes the coroutines whose awaited future is ready. An agent's answer
  settles on a backends-pool thread, and an actor-zeta future wakes nobody, so the agent wakes the
  issuing actor itself through `alias_actor_t::wake()` (a workaround for actor-zeta's missing
  self-wake); idle, the loop sleeps (a 1 s bound while something is in flight).
  Every handler's Tracy zone closes before its first `co_await` (the coroutines interleave on the
  loop thread).
- **Pool.** The agents do not belong to the actor: `backend_pool_t` owns them and is shared by every
  connection with the same `(dialect, host, port, username, database)`. Its capacity is the sum of
  their `pool_size` (with lazy opening above the summed `min_pool_size` and idle reaping after
  `idle_timeout_ms` driven by `alias_actor_t::loop_body`, never closing pinned slots or the last
  open slot while another slot is connecting). `free_locked()` prefers already-open slots. The actor
  leases a slot: its transaction's pinned slot, else a free one; with
  none free it appends a waiter to the pool (no thread held) up to the checkout timeout (default 60 s,
  `checkout_timeout_ms` / `set_checkout_timeout`; precision ~1 s), then `io_error` "no free connection of … within N ms
  (pool_size K)". A statement waiting for its own transaction's slot has no timeout (an end of the
  transaction given up would leave the slot pinned). The pool is a passive object under one mutex;
  a release or expiry may grant/fail a waiter of another actor and wakes it while holding the pool
  mutex (lock order pool → actor, so `drop_owner` cannot free the owner between the grant and its
  wake).
- **Agents.** Each agent owns its connector and the connector's `io_context`, which it runs on the
  pool thread for the length of one statement (the connector's deadlines and `cancel()` work as on
  any io_context); the actor sends an agent one statement at a time and schedules it on the backends
  pool (`runtime_t::backends_scheduler()`, sized in `config/CLAUDE.md`). Outside a transaction an agent
  pings only after sitting idle for `check_after_idle_ms` (default 30 s) and retries a read or discovery
  once on a stale transport error (never a write, never inside a transaction, and never after a timeout);
  a pinned connection is not reconnected (it would lose the transaction).
- **Every session checked.** A session an agent opens — `connect()` at startup, every reconnect
  (a lost connection, `reset_session`) — is checked before it serves (`check_session`) and set to read temporal values in one form: PostgreSQL
  `SET DateStyle = ISO; SET IntervalStyle = postgres; SET TimeZone = 'UTC'` (what `pg_to_chunk` parses), MySQL
  `SET SESSION time_zone = '+00:00'` (a TIMESTAMP read as the UTC instant `mysql_to_chunk` maps to TIMESTAMPTZ;
  a failure closes the session) then `SELECT @@SESSION.sql_mode`, a mode with `NO_BACKSLASH_ESCAPES` refused (`unimplemented_yet`: the
  generated literals double a backslash, which such a session would read as two characters); whether
  the mode is strict (`STRICT_TRANS_TABLES` / `STRICT_ALL_TABLES`) is kept: a write whose statement
  leaves an UPDATE's narrowing to the store into the column (`sql_gen::statement_needs_t::strict_store`,
  carried by `storage_run_write` to the agent's `write`) is refused on a session that is not
  (`unimplemented_yet`, nothing sent; `otterbrix/CLAUDE.md`, "an UPDATE assignment's narrowing cast"). A
  refused session, or one whose check failed, is closed and the agent connects again for the next
  statement, which asks again: a server replaced or reconfigured while OtterStax runs refuses its
  statements with that error, none of their SQL sent, until it serves under another mode.
  `session_refused()` tells startup that the refusal is the server's answer (`unusable`), not a
  failure to reach it. PostgreSQL needs no check: a string literal holding a backslash is an escape
  string constant `E'…'` (`otterbrix/CLAUDE.md`, "Literals"), read the same under either
  `standard_conforming_strings`; ClickHouse has no such mode.
- **Discovery.** At startup (`remote_backends_t::open`) the first agent connects and discovers on the
  calling thread (`discover_now`) before any agent serves; afterwards `discover` — a message of the
  actor after the contract's eighteen, run by a free agent — answers the session's registration of a
  table a statement missed (`catalog/CLAUDE.md`).
- **Names.** otterbrix keeps lower case; the backend's spelling of every table and column is the
  actor's, keyed by the table's oid and the columns' attoids: `registered_table_t`. It is kept in
  `federation.public.remote_names(table_oid, attoid, remote_name, remote_container, remote_type)` — a
  table row `(oid, 0, table, database-or-schema, NULL)`, a column row `(oid, attoid, column, NULL,
  type)` — `type` the backend's own where the dialect reads by it (ClickHouse's `system.columns`
  type, `ch_to_chunk`'s declared types), else NULL — which every DDL
  reply writes as `host_rows_t` in the DDL's own transaction, and which the startup hands back
  (`load_tables`).
- **Reads.** `storage_fetch_next_batch` (a table offered nothing was taken of): `SELECT <projected
  columns> FROM <table> [LIMIT n]` (`sql_gen::generate_table_read`), the answer conformed, pages of at
  most 1024 rows of the cursor (cursor id never 0, an empty page ends it), `storage_close_cursor`
  forgets it. `storage_total_rows` answers an estimate without a query (1000).
- **Offer.** An UPDATE / DELETE block is one statement or the offer is refused (`unimplemented_yet`:
  OtterStax numbers no remote row, `storage_update` / `storage_delete_rows` refuse); RETURNING on
  PostgreSQL and MySQL (every column of the table, `generation_options_t::returning`; the server answers
  what it has — MariaDB INSERT / DELETE … RETURNING and, from 13.0, UPDATE … RETURNING; anything else
  is the server's own refusal), refused on ClickHouse (its mutations answer no rows); ClickHouse inside a block
  refused. To write one table using a plain source table of the same connection, send
  `UPDATE t SET … FROM s WHERE …` or `DELETE FROM t USING s WHERE …` on either wire.
  OtterStax pushes one statement to the backend. For MySQL or MariaDB it generates
  `UPDATE t, s SET t.c = …` or `DELETE t FROM t, s`. Sending those MySQL forms to
  the OtterStax MySQL wire returns a syntax error (1149). The WHERE clause joins target and
  source. The generator qualifies each column with its table, and RETURNING columns with the
  target. Refused `unimplemented_yet`, never written as a single-table statement:
  a source on another connection or a local one, a source that is not a plain table, the target table
  itself as its source, ClickHouse (its mutations name one table), a LIMIT together with a second table
  (the offer and `check_dml_shape`; `otterbrix/CLAUDE.md`).
  Read blocks, top down: a relation (a SELECT block, a JOIN tree of the connection) the
  dialect says whole is taken (its answer the node's `output_types`); else, for a SELECT block of one
  table, its WHERE is taken with the conjuncts the dialect says, the others left as `residual` (the
  answer is the block's `projected_cols`); else the children are tried. A take keeps the block
  (`blocks_`) until its `storage_release_block`; `storage_run_block` generates the statement again with
  the statement's parameters (a rescan runs it again; on ClickHouse an answer column of a relation taken
  whole that carries a table column's name and type is declared with that column's `system.columns` type,
  so a Tuple's field names, which the wire does not carry, are the registered ones — a STRUCT has no
  cast in otterbrix, and the page must be the declared type), `storage_run_write` runs a taken write (its
  count the backend's; with RETURNING the rows of the PostgreSQL / MySQL statement, read as a scan). A write
  answers `write_answer_t {count, generated_id}`: of a MySQL INSERT the OK packet's `last_insert_id`,
  the receipt's `generated_id` the statement's first (an INSERT cut in several statements keeps the
  first statement's).
- **Writes.** `storage_append`: one `INSERT … VALUES` per chunk (at most `max_rows_per_write` rows a
  message), `awaits_publish = false`. The chunk holds every column of the table; `insert_defaults_t` names
  what the statement did not write: a column it did not name is left out of the INSERT (the backend's
  DEFAULT), a `DEFAULT` cell of VALUES is the keyword on PostgreSQL / MySQL (a column DEFAULT in every row
  of a chunk is left out of that INSERT; ClickHouse refuses any other `unimplemented_yet`). An INSERT with
  no column left (every value DEFAULT) names the table's first column, DEFAULT in every row, on PostgreSQL /
  MySQL; ClickHouse refuses it `unimplemented_yet`. Its rows are
  numbered across the statement's messages, which the actor counts per session (`inserts_`). ClickHouse: a write inside a transaction block
  (`ctx.txn.command_id != 0`) is `unimplemented_yet`; a mutation (UPDATE / DELETE) that failed on a
  part is killed by the agent (`kill_failed_mutation`: `KILL MUTATION WHERE database / table /
  mutation_id` of the one mutation the error names, `ch_failed_mutations`; the table is the one
  `storage_run_write` hands the agent's `write`), then its error answered — a KILL that failed adds its
  own; several mutations named together are left, the error says so.
- **Transactions** (PostgreSQL / MySQL). A request of a transaction block, or of a transaction that
  already wrote, runs on the slot pinned to `ctx.txn.transaction_id` from its first request to its
  end; an autocommit read takes any free slot. A block therefore holds one slot of its connection's
  backend pool while it is open: more open blocks than the pool's capacity (the sum of `pool_size`
  over the connections sharing that backend) make the next one wait up to the checkout timeout.
  A connection may use slots contributed by a sibling while they are idle.
- **EXPLAIN** (`begin_explain(session)` / `end_explain(session)`, sent by the session around the
  statement to every actor). In between, `storage_offer` of that session also has the backend explain:
  for each take it generates the statement with its values, runs `EXPLAIN <sql>` as a read of the
  statement (`explain_statement`: the block's slot and steps inside a block; a refusal fails the offer,
  so the statement) and answers the lines with the take — the connection, the SQL, the expected columns,
  the backend's plan. ClickHouse explains no mutation and is not asked. The contract has no place for the
  lines of a table no take covers (otterbrix's `transfer_scan`), so the actor keeps them
  (`explaining_`, in the order of the plan, with the scan's own LIMIT off the block's `read_cap`) and
  `end_explain` hands them to the session. An INSERT is offered nowhere: the session asks `explain_insert` for its
  statement without the values. Every statement has `Remote SQL` and `Expected`; which statements a kind of backend
  explains is `no_plan_of` (a switch without a default: a new kind must answer). `types/explain_text.hpp` is what the actor, the renderer
  (`runtime/explain_renderer.cpp`) and the session (`session/explain_scans.cpp`) agree on.
- **A failed statement** (`fail_statement(transaction_id, command_id, why)`, sent by an actor to its
  peers, `set_peers`). otterbrix opens every source of a plan at once, awaits all of them and answers the
  first error in the order of the plan; its storage contract has no message that stops a source. So an
  actor whose read failed (`storage_fetch_next_batch` / `storage_run_block` opening a cursor,
  `report_failure`) answers the statement's other reads with that error, here and on every peer
  (`stop_statement`): the ones waiting for a slot leave the pool's queue unsent (`cancel_statement`),
  the ones that arrive later are refused before any SQL (`failed_`, kept 60 s), the ones that run are
  answered at once while their agent finishes the statement and its rows are dropped (`reads_`,
  `settle_reads`; the slot stays busy until then). Every source therefore answers the first failure, so
  the error the client gets does not depend on the plan's order, nor on a PostgreSQL transaction the
  failure broke. The statement is its transaction id and command id, neither given twice. Never stopped:
  a write (RETURNING included) and a transaction step (a BEGIN / SAVEPOINT given up would leave a block
  without it after a ROLLBACK TO). `set_peers({})` on every actor comes before any of them is destroyed.
- **A closed connection** (`end_session(session)`, sent by `query_session_t::close` to every actor,
  not awaited). otterbrix's own ROLLBACK of a closed session is a statement for one of its executors,
  each of which runs one statement at a time, and every executor may be running a
  statement of another block waiting in the pool's queue for the slot the closed block holds: the
  ROLLBACK would wait for them until their checkout timeout. So the actor ends the session itself: its
  statements waiting for an agent are answered `connection_closed` at once and leave the queue; its
  transaction (any not preparing or prepared: a COMMIT that runs or ran is otterbrix's to end) gets
  ROLLBACK (or unpin) on the agent it holds — after the statement that agent runs, never in the queue
  of a free agent — then the compensations, and stays as a closed mark: every later request of it is
  refused an agent (`connection_closed`; an agent taken now would be pinned with nobody to end it),
  its COMMIT refused, and otterbrix's abort / release of it only forgets it. Each statement and each
  waiter carries its engine session (`ctx.session`, the scan's `session`). BEGIN before the first statement of a block (a read too: the block is one backend
  transaction, one REPEATABLE READ snapshot) and before an autocommit write; `SAVEPOINT s<sub_id>`
  before the first statement of a savepoint level (a read too: a failed PostgreSQL statement aborts
  the backend transaction until a ROLLBACK TO a savepoint set before it); `storage_prepare` = (the
  deferred DROPs, then) COMMIT — refused, the transaction is left for the abort that follows, which
  rolls it back and frees the agent; `abort_transaction` takes otterbrix's `revert_from_t`
  (`{sub_id, command_id}`): `{0, 0}` = ROLLBACK (or unpin for an agent
  pinned without BEGIN) plus the MySQL / ClickHouse compensations, the last first — each recorded
  only once its DDL ran; `{k, 0}` = `ROLLBACK TO` the oldest backend savepoint of a
  level ≥ k, the later ones forgotten; `{0, c}` = the statement of command c alone, which otterbrix
  asks for when it could not record a statement of a block: ROLLBACK when the backend transaction
  began with it, `ROLLBACK TO` a savepoint set for it or after it, else refused
  (`unimplemented_yet`, nothing sent: a backend savepoint is set per level, not per statement, and a
  ROLLBACK would take the block's earlier writes) — otterbrix logs the refusal; `storage_release_prepared` without a prepare = ROLLBACK (a
  block that only read) or unpin. The agent marks its transaction broken by a failed statement
  (PostgreSQL: any; MySQL: `write_conflict` — a deadlock / lock wait timeout, rolled back whole — or
  a lost connection): only ROLLBACK (and on PostgreSQL the ROLLBACK TO a savepoint set before the
  failure) runs on it, its COMMIT is a ROLLBACK and refused, and a PostgreSQL COMMIT answered with
  the tag ROLLBACK is refused too.
- **An unreachable backend.** A connect an agent tried before a statement or a discovery (its
  connection lost or never opened) that failed marks the backend unreachable for 10 s
  (`reachability_t`, owned by the pool, `set_unreachable_interval` for tests; no config key, no
  timer): until then every agent that would have to connect answers at once `io_error` `the backend
  is unreachable …` without trying; the first one after it tries again, and a connect that succeeds
  clears the mark. A connection that is connected is not affected. Two connections sharing the
  backend share its mark (same key = same physical target).
- **Columns.** A client's ADD COLUMN / DROP COLUMN changes the actor's columns of the table only for
  its own transaction until it ended (`registered_column_t::added_by` / `dropped_by`,
  `visible_columns`): `projected_cols` are positions among the columns of the scan's snapshot, which
  in otterbrix keeps the dropped column and lacks the added one for every other transaction until the
  COMMIT. Applied at `storage_release_prepared` after a prepare, undone otherwise; a table a
  transaction created is forgotten again if it did not commit.
- **DDL.** On the registration session (`registration_session()`, catalog/registration.hpp) a
  CREATE / DROP / ADD COLUMN / DROP COLUMN only records the table (the spelling staged by the
  registration). On a client's session: PostgreSQL in the backend transaction (COMMIT at prepare);
  MySQL / ClickHouse at once with a compensating DROP at abort; a DROP TABLE / DROP COLUMN waits for the
  prepare. Every reply is `ddl_reply_t{false, remote_names rows}`. CREATE / DROP INDEX of a remote
  table never reaches the actor: otterbrix refuses it (`unimplemented_yet`).

## Contracts

- `backends::remote_backends_t` owns one `backend_group_t` per physical backend: the pool (with the
  agents of every connection whose `backend_key_t` matches) and the connection actors that use it.
  `open()` contributes `pool_size` agents per configured connection to its group's pool — an unreachable one included (its
  agents connect on their first statement, its statements fail at the connection), one whose server
  cannot be written to left out (a MySQL session under `NO_BACKSLASH_ESCAPES`, an agent's
  `check_session`: no actor, no address, a statement naming it refused by the engine). All pools are
  frozen before the actors are spawned; `backend_group_t` declares the pool first, so the actors are
  destroyed before it and an actor's `backend_pool_t&` never dangles. `remote_backends_t::primitives()`
  is the map (one address per connection). Shutdown, after the engine: `pool.cancel_all()` on every
  group (the running statements aborted through the connector's `cancel()`, `connectors/CLAUDE.md`;
  later ones refused) → `runtime_t::stop_backends()` → the groups destroyed (actors, then pools).
  A MySQL reconnect in progress is ended by `cancel()` too.
- The requests of one transaction run on its agent in the order they were started; the loop never
  blocks on an agent.
- Nothing throws; a refusal is a `core::error_t` with the backend's code and text.

## Tests

`tests/federation/` (`test_federation`): a real otterbrix (`otterbrix::base_otterbrix_t`) opened with
one connection actor per connection, each over a `backend_pool_t` of fake agents
(`tests/federation/federation_fixture.hpp`,
`tests/mock/fake_backend.hpp`: canned tables, a log of every statement and transaction step, answers
settled on the pool's threads on demand): registration
without SQL, restarts (no DDL, the spelling kept, a dropped table, a changed column, an unreachable
connection), registration after a miss, ownership; scans (2500 rows in chunks of ≤ 1024, projection
order, an empty table, a refusal, a JOIN with a local table, two sessions over asynchronous answers,
the loop asleep while a statement runs, the checkout queue and its timeout, an unreachable
connection);
the offer per dialect (a SELECT block, GROUP BY, a JOIN of one connection, a residual WHERE,
UPDATE / DELETE whole, a refused UPDATE — one whose source is a local table —, RETURNING, an UPDATE
narrowing its value to the column on a strict and a non-strict MySQL session and on ClickHouse); the
two-table statements as the generator writes them (`tests/unit/parser/test_query_gen.cpp`: `DELETE ... USING`
and `UPDATE ... FROM` per dialect, through the parser, pushed down with the source resolved; a LIMIT
with a second table and an unresolved source refused). A live check on rc-8 confirmed both
forms on PostgreSQL and MariaDB, including the affected-row count, the stored rows and the
unchanged source table. There is no automated end-to-end case for these forms in the suite.
Transactions (autocommit, a block, ROLLBACK,
ROLLBACK TO, a reader's unpin, a refused write, ClickHouse, a client's DDL and its refusals, a broken
PostgreSQL / MySQL transaction); a failed branch of a statement over several connections
(`tests/federation/test_federation_failures.cpp`: its error at once whatever the plan's order, the waiting
and later reads unsent, the same inside a block, the block going on from its savepoint, other statements
untouched, an INSERT … SELECT that writes nothing); `conform_to_result`. `tests/unit/connectors/test_backend_agent.cpp`
(`test_unit_connectors`): the agent's transaction statements per dialect, a failed COMMIT, cancel, a
write relying on a strict `sql_mode` refused on a session without one, and
the actor's checkout (a transaction's agent, the queue, `pool_size` open blocks, the shutdown, a closed
connection's block ended on its agent and its waiting statement out of the queue). Session level
(`tests/session/test_session_lifetime.cpp`): a closed block's agent serving the blocks that wait for
it while every engine executor runs one of them, a waiting statement leaving the queue with its
connection's close.
