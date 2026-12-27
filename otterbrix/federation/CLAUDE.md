# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Role

`otterbrix/federation/` (library `otterstax_federation`) holds only the shared federation metadata
and backend reachability primitives. The backend actors, pool, per-dialect session actors, and
direct chunk converters moved to the vertical backend modules under `backends/`:

- `backends/common/`: `backend_actor_t` (`backends/common/backend_actor.hpp`, `backends/common/backend_actor.cpp`), `backend_session_t` (`backends/common/backend_session.hpp`), `backend_pool_t` / `backend_group_t` (`backends/common/backend_pool.hpp`, `backends/common/backend_pool.cpp`), `backends/common/cast_fallback.hpp`, `backends/common/cast_fallback.cpp`, `backends/common/converter_utils.hpp`, `backends/common/explain_support.hpp`, `backends/common/explain_support.cpp`, `backends/common/remote_names.hpp`, `backends/common/remote_names.cpp`, `backends/common/scan_sql.hpp`, `backends/common/scan_sql.cpp`, `backends/common/scheduled_session_base.hpp`, `backends/common/scheduled_session_base.cpp`, `backends/common/stream_window.hpp`.
- `backends/clickhouse/`: `clickhouse_session_t`, `chunk_converter`.
- `backends/postgresql/`: `pg_session_t`, `chunk_converter`.
- `backends/mysql/`: `mysql_session_t`, `chunk_converter`.

`otterstax_federation` stays intentionally lightweight with no connector, pool, or actor
dependencies so `catalog_discovery`, `backends/common/`, and each dialect module can share these
types directly.

## Files

| File | What |
|------|------|
| `otterbrix/federation/metadata.hpp`, `otterbrix/federation/metadata.cpp` | `federation.public.remote_names` (the host table of the backends' spelling), `fold_identifier`, `remote_table_name_t`, `generator_name`, `discovered_table_t` / `discovered_tables_t` |
| `otterbrix/federation/reachability.hpp` | `reachability_t`: the mark a failed connect of a backend leaves for 10 s, owned by `backend_pool_t` and read by its dialect sessions before they connect |
