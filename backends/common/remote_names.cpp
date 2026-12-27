// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/remote_names.hpp"

#include <components/vector/data_chunk.hpp>

#include <algorithm>
#include <utility>

namespace otterstax::backends {
    namespace disk = services::disk;
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;

    std::uint64_t max_rows_per_write(backend_type_t kind) noexcept {
        return dialect_capabilities_for(kind).max_rows_per_write;
    }

    std::string_view dialect_kind_name(backend_type_t kind) noexcept {
        switch (kind) {
            case backend_type_t::MySQL:
                return "MySQL";
            case backend_type_t::PostgreSQL:
                return "PostgreSQL";
            case backend_type_t::ClickHouse:
                return "ClickHouse";
        }
        return "unknown";
    }

    std::vector<registered_column_t> visible_columns(const registered_table_t& table, std::uint64_t transaction) {
        std::vector<registered_column_t> out;
        out.reserve(table.columns.size());
        for (const auto& column : table.columns) {
            const bool added_elsewhere = column.added_by && *column.added_by != transaction;
            const bool dropped_here = column.dropped_by && *column.dropped_by == transaction;
            if (!added_elsewhere && !dropped_here) {
                out.push_back(column);
            }
        }
        return out;
    }

    std::string savepoint_name(std::uint64_t sub_id) { return "s" + std::to_string(sub_id); }

    disk::host_rows_t names_insert(std::pmr::memory_resource* resource,
                                   oid_t names_table,
                                   const registered_table_t& table,
                                   std::span<const registered_column_t> columns,
                                   bool with_table) {
        using federation::remote_names_layout;
        disk::host_rows_t rows{};
        rows.insert = std::pmr::vector<data_chunk_t>{resource};
        rows.delete_keys = std::pmr::vector<data_chunk_t>{resource};
        rows.table = names_table;
        if (rows.table == components::catalog::INVALID_OID) {
            return rows;
        }
        std::pmr::vector<complex_logical_type> types{resource};
        types.reserve(remote_names_layout::count);
        for (std::size_t i = 0; i < remote_names_layout::count; ++i) {
            complex_logical_type type{i < remote_names_layout::remote_name ? logical_type::OID : logical_type::TEXT};
            type.set_alias(std::string{remote_names_layout::names[i]});
            types.push_back(std::move(type));
        }
        const std::size_t total = columns.size() + (with_table ? 1 : 0);
        for (std::size_t written = 0; written < total;) {
            const auto count = std::min<std::size_t>(total - written, components::vector::DEFAULT_VECTOR_CAPACITY);
            data_chunk_t chunk(resource, types, count);
            for (std::size_t row = 0; row < count; ++row) {
                const auto at = written + row;
                const bool table_row = with_table && at == 0;
                const auto* column = table_row ? nullptr : &columns[at - (with_table ? 1 : 0)];
                chunk.set_value(remote_names_layout::table_oid, row, table.oid);
                // Table-level row carries attoid 0, matching pg_attribute conventions.
                chunk.set_value(remote_names_layout::attoid, row, table_row ? oid_t{} : column->attoid);
                chunk.set_value(remote_names_layout::remote_name,
                                row,
                                std::string_view{table_row ? table.remote : column->remote});
                if (table_row) {
                    chunk.set_value(remote_names_layout::remote_container, row, std::string_view{table.container});
                } else {
                    chunk.data[remote_names_layout::remote_container].set_null(row, true);
                }
                if (table_row || column->remote_type.empty()) {
                    chunk.data[remote_names_layout::remote_type].set_null(row, true);
                } else {
                    chunk.set_value(remote_names_layout::remote_type, row, std::string_view{column->remote_type});
                }
            }
            chunk.set_cardinality(count);
            rows.insert.push_back(std::move(chunk));
            written += count;
        }
        return rows;
    }

    disk::host_rows_t names_delete(std::pmr::memory_resource* resource,
                                   oid_t names_table,
                                   std::size_t key_column,
                                   std::span<const oid_t> keys) {
        disk::host_rows_t rows{};
        rows.insert = std::pmr::vector<data_chunk_t>{resource};
        rows.delete_keys = std::pmr::vector<data_chunk_t>{resource};
        rows.table = names_table;
        if (rows.table == components::catalog::INVALID_OID || keys.empty()) {
            return rows;
        }
        rows.delete_column = key_column;
        complex_logical_type type{logical_type::OID};
        type.set_alias(std::string{federation::remote_names_layout::names[key_column]});
        std::pmr::vector<complex_logical_type> types{resource};
        types.push_back(type);
        for (std::size_t written = 0; written < keys.size(); written += components::vector::DEFAULT_VECTOR_CAPACITY) {
            const auto count =
                std::min<std::size_t>(keys.size() - written, components::vector::DEFAULT_VECTOR_CAPACITY);
            data_chunk_t chunk(resource, types, count);
            for (std::size_t row = 0; row < count; ++row) {
                chunk.set_value(0, row, keys[written + row]);
            }
            chunk.set_cardinality(count);
            rows.delete_keys.push_back(std::move(chunk));
        }
        return rows;
    }
} // namespace otterstax::backends
