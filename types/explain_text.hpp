// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// What the parts that make an EXPLAIN agree on. The backend actor describes what its connection gets
// (federation::alias_actor_t, the offer), otterbrix builds the plan and calls OtterStax's renderer
// (runtime::render_explain) for the text, and the session puts the reads of whole tables in their lines
// (session::place_scans): otterbrix's plan carries no lines for those.
namespace otterstax::explain {

    // The slot of OtterStax's renderer (execution_plan_t::explain_render_id); 0 is otterbrix's own.
    inline constexpr std::uint32_t render_id = 1;

    // The first detail line of a pushed-down node: the prefix, then the connection ("pg (PostgreSQL)").
    inline constexpr std::string_view pushed_prefix = "Pushed down to: ";

    // Ends the line of an access to a table, which the renderer knows nothing more of:
    // `mark <access> <relation> mark <indent of its details>`.
    inline constexpr char table_mark = '\x01';
    enum class access_t : char
    {
        remote_read = 'r',
        remote_insert = 'w',
        local_read = 'l',
    };

    // Who computes a line of the plan.
    inline constexpr std::string_view by_engine = "  [OtterStax]";
    inline std::string pushed_to(std::string_view connection) {
        return "  [pushed down to " + std::string{connection} + "]";
    }
    inline std::string read_from(std::string_view connection) {
        return "  [table read from " + std::string{connection} + "]";
    }

    inline std::string written_to(std::string_view connection) {
        return "  [rows computed by OtterStax, written to " + std::string{connection} + "]";
    }

    // A Kafka object. Kafka stores messages and computes nothing: a SOURCE's table holds what was received before the
    // query, a write publishes what OtterStax computed.
    inline constexpr std::string_view received_from_kafka = "  [OtterStax, rows received earlier from Kafka]";
    inline constexpr std::string_view read_from_kafka = "  [messages read from Kafka]";
    inline constexpr std::string_view published_to_kafka = "  [rows computed by OtterStax, published to Kafka]";
    inline constexpr std::string_view no_kafka_plan = "Remote plan: not available, Kafka runs no queries";

    // A ClickHouse UPDATE / DELETE is a mutation, which ClickHouse does not count: the backend actor expects no
    // rows of it, and the client gets 0 rows changed (the session's `Result:` line, when the statement's Expected
    // line is this one).
    inline constexpr std::string_view uncounted_mutation = "no rows, ClickHouse does not count what a mutation changes";
    inline constexpr std::string_view uncounted_mutation_result =
        "0 rows changed, ClickHouse does not count what a mutation changes";

    // Nothing runs, so the result of a sub-query is not known: otterbrix plans the statement that reads
    // it with a NULL, which its SQL and the backend's plan of it then show.
    inline constexpr std::string_view sub_query_note =
        "its result is NULL in the statements above, as it is known only when the query runs";

    // An access to a table of a connection that otterbrix makes itself, the read of a whole table or an INSERT: the
    // relation as otterbrix names it (connection.database.schema.table), the connection, the lines under it.
    struct scan_t {
        std::string relation;
        std::string connection;
        std::vector<std::string> lines;
    };

    // The columns an INSERT names, in its order; none: the table's first `width` (every one without it). The
    // positions among them of those DEFAULT in every row, which the backend is not sent.
    struct insert_t {
        std::vector<std::string> columns;
        std::optional<std::size_t> width;
        std::vector<std::size_t> default_columns;
        bool returning{false};
    };

    // A column's type as an EXPLAIN writes it.
    inline std::string type_text(const components::types::complex_logical_type& type) {
        using components::types::logical_type;
        switch (type.type()) {
            case logical_type::BOOLEAN:
                return "BOOLEAN";
            case logical_type::TINYINT:
                return "TINYINT";
            case logical_type::SMALLINT:
                return "SMALLINT";
            case logical_type::INTEGER:
                return "INTEGER";
            case logical_type::BIGINT:
                return "BIGINT";
            case logical_type::HUGEINT:
                return "HUGEINT";
            case logical_type::UTINYINT:
                return "UTINYINT";
            case logical_type::USMALLINT:
                return "USMALLINT";
            case logical_type::UINTEGER:
                return "UINTEGER";
            case logical_type::UBIGINT:
                return "UBIGINT";
            case logical_type::UHUGEINT:
                return "UHUGEINT";
            case logical_type::FLOAT:
                return "FLOAT";
            case logical_type::DOUBLE:
                return "DOUBLE";
            case logical_type::DECIMAL: {
                const auto* decimal =
                    static_cast<const components::types::decimal_logical_type_extension*>(type.extension());
                return decimal == nullptr ? "DECIMAL"
                                          : "DECIMAL(" + std::to_string(decimal->width()) + "," +
                                                std::to_string(decimal->scale()) + ")";
            }
            case logical_type::DATE:
                return "DATE";
            case logical_type::TIME:
                return "TIME";
            case logical_type::TIME_TZ:
                return "TIMETZ";
            case logical_type::TIMESTAMP:
                return "TIMESTAMP";
            case logical_type::TIMESTAMP_TZ:
                return "TIMESTAMPTZ";
            case logical_type::INTERVAL:
                return "INTERVAL";
            case logical_type::TEXT:
                return "TEXT";
            case logical_type::BLOB:
                return "BLOB";
            case logical_type::BIT:
                return "BIT";
            case logical_type::UUID:
                return "UUID";
            case logical_type::ENUM:
                return "ENUM";
            case logical_type::STRUCT:
                return "STRUCT";
            case logical_type::MAP:
                return "MAP";
            case logical_type::LIST:
            case logical_type::ARRAY:
                return type_text(type.child_type()) + "[]";
            default:
                return "type " + std::to_string(static_cast<int>(type.type()));
        }
    }

    inline std::string columns_text(std::span<const components::types::complex_logical_type> types) {
        std::string out;
        for (const auto& type : types) {
            out += (out.empty() ? "" : ", ") + (type.has_alias() ? type.alias() : std::string{"?"}) + " " +
                   type_text(type);
        }
        return out.empty() ? "no columns" : out;
    }

    // The answer of an EXPLAIN: one column of text, a row per line.
    inline std::vector<std::string> lines_of(const std::pmr::vector<components::vector::data_chunk_t>& chunks) {
        std::vector<std::string> lines;
        for (const auto& chunk : chunks) {
            for (std::uint64_t row = 0; row < chunk.size(); ++row) {
                lines.emplace_back(chunk.data[0].get_value<std::string_view>(row));
            }
        }
        return lines;
    }
    inline std::pmr::vector<components::vector::data_chunk_t> chunks_of(std::pmr::memory_resource* resource,
                                                                        const std::vector<std::string>& lines) {
        std::pmr::vector<components::types::complex_logical_type> types(resource);
        types.emplace_back(components::types::logical_type::TEXT, "QUERY PLAN");
        std::pmr::vector<components::vector::data_chunk_t> chunks(resource);
        const std::size_t capacity = components::vector::DEFAULT_VECTOR_CAPACITY;
        for (std::size_t from = 0; from < lines.size(); from += capacity) {
            const auto count = std::min(capacity, lines.size() - from);
            auto& chunk = chunks.emplace_back(resource, types, count);
            for (std::size_t i = 0; i < count; ++i) {
                chunk.set_value(0, i, std::string_view{lines[from + i]});
            }
            chunk.set_cardinality(count);
        }
        return chunks;
    }

} // namespace otterstax::explain
