// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "otterbrix/backend_type.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace config {
    // Plain-data descriptors for the connection config file. These carry no
    // connector dependencies; backend_manager_t::open (backends) and
    // backends::register_s3_aliases (s3) convert them into the
    // connector-specific parameter structs when they register connections at
    // startup.

    // The physical connections an entry contributes to its backend pool when it names no `pool_size`.
    // Entries with the same (dialect, host, port, username, database) share one pool; its capacity is
    // the sum of their `pool_size`.
    inline constexpr std::int32_t default_pool_size = 4;
    inline constexpr std::int32_t default_idle_timeout_ms = 60'000;
    inline constexpr std::int32_t default_check_after_idle_ms = 30'000;
    inline constexpr std::int32_t default_checkout_timeout_ms = 60'000;
    inline constexpr std::int32_t default_connect_timeout_ms = 10'000;
    inline constexpr std::int32_t default_statement_timeout_ms = 90'000;
    inline constexpr std::int32_t default_connect_backoff_ms = 10'000;
    inline constexpr std::int32_t default_window_size = 4;

    // Result delivery mode of one backend pool: buffered in full or streamed in chunks.
    enum class FetchMode : std::uint8_t {
        Buffer,
        Stream,
    };

    // Pool & driver knobs of one physical backend (`backends.<dialect>[].pool`).
    struct BackendPoolConfig {
        std::int32_t max_size = default_pool_size;                        // >= 1
        std::int32_t min_size = -1;                                       // -1 = max_size (eager), else 0..max_size
        std::int32_t idle_timeout_ms = default_idle_timeout_ms;           // >= 0 (0 = never close idle slots)
        std::int32_t check_after_idle_ms = default_check_after_idle_ms;   // >= 0 (0 = ping before every statement)
        std::int32_t checkout_timeout_ms = default_checkout_timeout_ms;   // >= 1
        std::int32_t connect_timeout_ms = default_connect_timeout_ms;     // >= 1
        std::int32_t statement_timeout_ms = default_statement_timeout_ms; // >= 0 (0 = no statement deadline)
        std::int32_t connect_backoff_ms = default_connect_backoff_ms;     // >= 0 (0 = no unreachable backoff)
        FetchMode fetch_mode = FetchMode::Buffer;                         // buffer (default) or stream
        std::int32_t window_size = default_window_size;                   // >= 1 (in-flight chunks for stream mode)

        [[nodiscard]] std::int32_t effective_min_size() const noexcept {
            return min_size < 0 ? max_size : min_size;
        }
    };

    // One physical backend pool (`backends.{postgresql,mysql,clickhouse}[]`).
    // Each entry owns its own backend_pool_t keyed by `name` (two entries may target
    // the same physical server to isolate workloads with different pool/timeout budgets).
    struct BackendDesc {
        std::string name;
        backend_type_t kind{backend_type_t::PostgreSQL};
        std::string host;
        std::string port;
        std::string username;
        std::string password;
        std::string database;
        BackendPoolConfig pool;
    };

    // One logical SQL alias (`aliases[]`) bound to a declared BackendDesc by `backend`.
    struct AliasDesc {
        std::string alias;
        std::string backend;
        std::string schema; // PostgreSQL only; empty = every user schema of the database
        std::string table;  // optional discovery filter
    };

    // Legacy `connections:` descriptors (no per-entry pool knobs beyond `pool_size`;
    // parsed into `backends` + `aliases` with default BackendPoolConfig).
    struct MysqlConnectionDesc {
        std::string alias;
        std::string host;
        std::string port;
        std::string username;
        std::string password;
        std::string database;
        std::string table;
        std::int32_t pool_size = default_pool_size; // >= 1
    };

    struct PgConnectionDesc {
        std::string alias;
        std::string host;
        std::string port;
        std::string username;
        std::string password;
        std::string database;
        std::string schema; // PostgreSQL schema; empty: every user schema of the database
        std::string table;
        std::int32_t pool_size = default_pool_size; // >= 1
    };

    struct ChConnectionDesc {
        std::string alias;
        std::string host;
        std::string port;
        std::string username;
        std::string password;
        std::string database;
        std::string table;
        std::int32_t pool_size = default_pool_size; // >= 1
    };

    struct S3CredentialDesc {
        std::string alias;
        std::string access_key;
        std::string secret_key;
        std::string region;        // optional
        std::string session_token; // optional — for IAM roles
        std::string endpoint;      // optional — for RustFS / custom S3-compatible endpoints
    };

    // Aggregate parsed from the connection config file: the single source of truth
    // for every remote backend, SQL alias and s3 alias known to the server.
    // New configs populate `backends` + `aliases` directly; legacy `connections:`
    // configs populate `mysql`/`postgresql`/`clickhouse` AND normalize them into
    // `backends` + `aliases` with default BackendPoolConfig.
    struct ConnectionsConfig {
        std::vector<BackendDesc> backends;
        std::vector<AliasDesc> aliases;
        std::vector<MysqlConnectionDesc> mysql;
        std::vector<PgConnectionDesc> postgresql;
        std::vector<ChConnectionDesc> clickhouse;
        std::vector<S3CredentialDesc> s3;
    };

    // Startup retry policy for opening remote backend connections. A slow backend
    // (e.g. a DB still booting) fails the connect or the discovery of the startup;
    // backend_manager_t::open retries up to max_attempts, sleeping delay_ms between tries.
    // max_attempts <= 1 means a single attempt (no retry). Applies to
    // mysql/postgresql/clickhouse — s3 aliases are only stored, not opened.
    struct ConnectionRetryConfig {
        std::int32_t max_attempts = 1;
        std::int32_t delay_ms = 1000;
    };
} // namespace config
