// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <cassert>
#include <cstdint>

// The SQL dialect of a remote backend: what the generator
// (otterbrix/query_generation/sql_query_generator.hpp) writes a statement in.
enum class backend_type_t : uint8_t
{
    MySQL = 1,
    PostgreSQL = 2,
    ClickHouse = 5
};

inline constexpr std::uint16_t default_mysql_port = 3306;
inline constexpr std::uint16_t default_postgresql_port = 5432;
inline constexpr std::uint16_t default_clickhouse_port = 9000;

[[nodiscard]] constexpr std::uint16_t default_port(backend_type_t kind) noexcept {
    switch (kind) {
        case backend_type_t::MySQL:
            return default_mysql_port;
        case backend_type_t::PostgreSQL:
            return default_postgresql_port;
        case backend_type_t::ClickHouse:
            return default_clickhouse_port;
    }
    assert(false && "unknown backend_type_t");
    return 0;
}

[[nodiscard]] constexpr const char* backend_type_name(backend_type_t kind) noexcept {
    switch (kind) {
        case backend_type_t::MySQL:
            return "MySQL";
        case backend_type_t::PostgreSQL:
            return "PostgreSQL";
        case backend_type_t::ClickHouse:
            return "ClickHouse";
    }
    assert(false && "unknown backend_type_t");
    return "unknown";
}
