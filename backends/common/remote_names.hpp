// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_session.hpp"

#include <services/disk/storage_contract.hpp>

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::backends {
    struct dialect_capabilities_t {
        bool transactions{true};
        bool returning{true};
        bool explain_mutations{true};
        bool ddl_in_transaction{false};
        std::uint64_t max_rows_per_write{1000};
    };

    [[nodiscard]] constexpr dialect_capabilities_t dialect_capabilities_for(backend_type_t kind) noexcept {
        switch (kind) {
            case backend_type_t::ClickHouse:
                return dialect_capabilities_t{.transactions = false,
                                              .returning = false,
                                              .explain_mutations = false,
                                              .ddl_in_transaction = false,
                                              .max_rows_per_write = 10'000};
            case backend_type_t::PostgreSQL:
                return dialect_capabilities_t{.transactions = true,
                                              .returning = true,
                                              .explain_mutations = true,
                                              .ddl_in_transaction = true,
                                              .max_rows_per_write = 1'000};
            case backend_type_t::MySQL:
                return dialect_capabilities_t{.transactions = true,
                                              .returning = true,
                                              .explain_mutations = true,
                                              .ddl_in_transaction = false,
                                              .max_rows_per_write = 1'000};
        }
        return dialect_capabilities_t{};
    }

    [[nodiscard]] std::uint64_t max_rows_per_write(backend_type_t kind) noexcept;
    [[nodiscard]] std::string_view dialect_kind_name(backend_type_t kind) noexcept;
    // Columns of `table` visible to `transaction` in declared order.
    [[nodiscard]] std::vector<registered_column_t> visible_columns(const registered_table_t& table,
                                                                     std::uint64_t transaction);
    [[nodiscard]] std::string savepoint_name(std::uint64_t sub_id);

    [[nodiscard]] services::disk::host_rows_t names_insert(std::pmr::memory_resource* resource,
                                                           oid_t names_table,
                                                           const registered_table_t& table,
                                                           std::span<const registered_column_t> columns,
                                                           bool with_table);
    [[nodiscard]] services::disk::host_rows_t names_delete(std::pmr::memory_resource* resource,
                                                           oid_t names_table,
                                                           std::size_t key_column,
                                                           std::span<const oid_t> keys);
} // namespace otterstax::backends
