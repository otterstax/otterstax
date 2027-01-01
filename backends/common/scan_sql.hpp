// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_session.hpp"
#include "backends/common/remote_names.hpp"

#include <components/expressions/expression.hpp>
#include <components/logical_plan/detached_block.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <components/table/row_version_manager.hpp>
#include <core/result_wrapper.hpp>
#include <services/disk/storage_contract.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace sql_gen {
    struct statement_needs_t;
} // namespace sql_gen

namespace otterstax::backends {
    // UTC-equivalence for the pushdown's zone checks: the session zone has offset
    // zero at both 2025 solstices. A zone with a different historical offset but
    // the same 2025 offsets is accepted (there is no zone-name accessor yet).
    inline bool session_is_utc(const services::disk::execution_context_t& ctx) {
        using namespace core::date;
        const auto offset = [&](int64_t days) {
            return ctx.session_tz.offset_at(timestamptz_t{microseconds{days * 86400LL * 1000000LL}}).count();
        };
        return offset(9486) == 0 && offset(9303) == 0; // 2025-12-21 and 2025-06-21
    }

    // A taken block (storage_offer) kept until storage_release_block.
    struct take_t {
        std::uint64_t block{0};
        components::logical_plan::node_ptr node;
        bool write{false};
        bool table_read{false};
        oid_t table{components::catalog::INVALID_OID};
        std::vector<std::size_t> columns;
        std::vector<components::expressions::expression_ptr> where;
        std::int64_t limit{-1};
        std::vector<components::types::complex_logical_type> types;
    };

    // A whole-table scan left to otterbrix during EXPLAIN.
    struct whole_read_t {
        std::string relation;
        std::string sql;
        std::vector<components::types::complex_logical_type> types;
    };

    using block_map_t = std::map<std::uint64_t, std::unique_ptr<components::logical_plan::detached_block_t>>;
    using take_map_t = std::map<std::string, take_t>;
    using table_lookup_fn = std::function<std::optional<registered_table_t>(oid_t)>;

    struct offer_state_t {
        std::pmr::memory_resource* resource{nullptr};
        const alias_t* alias{nullptr};
        std::string_view folded_name;
        dialect_capabilities_t capabilities;
        block_map_t* blocks{nullptr};
        take_map_t* takes{nullptr};
        std::uint64_t* next_block_id{nullptr};
        std::uint64_t* next_take_id{nullptr};
        table_lookup_fn lookup_table;
        bool session_utc{false}; // set by offer_block from its context
    };

    [[nodiscard]] std::string container_of(const std::map<oid_t, registered_table_t>& tables,
                                           backend_type_t kind,
                                           const qualified_name_t& name);
    [[nodiscard]] qualified_name_t generator_target(backend_type_t kind, const registered_table_t& table);
    [[nodiscard]] std::vector<std::string> remote_columns_of(const registered_table_t& table);
    [[nodiscard]] components::types::complex_logical_type named_column_type(const registered_column_t& column);
    [[nodiscard]] std::optional<std::string> declared_column_type(const registered_column_t& column);
    [[nodiscard]] bool in_block(const components::table::transaction_data& txn) noexcept;
    [[nodiscard]] bool node_returns_rows(const components::logical_plan::node_t& node);

    [[nodiscard]] core::result_wrapper_t<std::string>
    generate_scan_sql(std::pmr::memory_resource* resource,
                      backend_type_t kind,
                      const registered_table_t& table,
                      std::span<const std::size_t> positions,
                      std::int64_t limit);

    [[nodiscard]] core::result_wrapper_t<std::string>
    take_sql(std::pmr::memory_resource* resource,
             backend_type_t kind,
             const take_t& take,
             const block_map_t& blocks,
             const table_lookup_fn& lookup_table,
             const components::vector::storage_parameters* parameters,
             bool placeholders,
             bool returning,
             bool session_utc,
             sql_gen::statement_needs_t* needs = nullptr);

    [[nodiscard]] core::result_wrapper_t<std::pmr::vector<services::disk::block_take_t>>
    offer_block(const services::disk::execution_context_t& ctx,
                std::unique_ptr<components::logical_plan::detached_block_t> block,
                const components::vector::storage_parameters& parameters,
                std::vector<whole_read_t>* whole_reads,
                offer_state_t& state);
} // namespace otterstax::backends
