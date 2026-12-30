// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "sql_query_generator.hpp"

#include <components/expressions/expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <components/types/types.hpp>

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace sql_gen::detail {
    struct source_column_t {
        std::string sql;
        std::optional<components::types::complex_logical_type> type;
        // True for ClickHouse outer-JOIN non-Nullable columns (Array/Tuple/Map) that pad with defaults instead of NULL.
        bool padded_without_null{false};
    };
    using source_columns_t = std::vector<source_column_t>;

    struct gen_ctx_t {
        backend_type_t backend;
        const components::logical_plan::storage_parameters* parameters;
        std::pmr::memory_resource* resource;
        std::pmr::memory_resource* scratch{nullptr};
        core::error_t error{core::error_t::no_error()};

        std::string_view clause{"query"};
        const std::pmr::unordered_map<std::string_view, const components::expressions::expression_i*>* aliases{nullptr};
        bool expand_computed_aliases{false};
        const qualified_name_t* left_table{nullptr};
        const qualified_name_t* right_table{nullptr};
        std::size_t left_width{0};
        components::expressions::source_element_id_t left_element{components::expressions::NO_SOURCE_ELEMENT};
        components::expressions::source_element_id_t right_element{components::expressions::NO_SOURCE_ELEMENT};
        const sql_gen::column_map_t* columns{nullptr};
        const sql_gen::column_map_t* left_columns{nullptr};
        const sql_gen::column_map_t* right_columns{nullptr};
        sql_gen::generation_options_t options{};
        const source_columns_t* source{nullptr};
        const source_columns_t* left_source{nullptr};
        const source_columns_t* right_source{nullptr};
        std::span<const sql_gen::relation_t> relations{};
        int next_alias{0};
        const std::vector<std::string>* output_names{nullptr};
        bool clickhouse_outer_join{false};
        bool keys_name_outputs{false};
        bool strict_store{false};
        bool values_rows{false};
        bool values_text_datetime{false};
        // backend_has_client_zone, once asked.
        std::optional<bool> client_is_utc{};

        bool failed() const noexcept { return error.contains_error(); }
        void fail(core::error_code_t code, std::string_view msg) {
            if (!failed()) {
                error = core::error_t(code, std::pmr::string{msg.data(), msg.size(), resource});
            }
        }
        void fail(core::error_code_t code, std::string_view msg, const std::string& detail) {
            if (!failed()) {
                std::pmr::string what{msg.data(), msg.size(), resource};
                what.append(detail.data(), detail.size());
                error = core::error_t(code, std::move(what));
            }
        }
        void fail_clause(core::error_code_t code, std::string_view suffix) {
            if (!failed()) {
                std::pmr::string what{clause.data(), clause.size(), resource};
                what.append(suffix.data(), suffix.size());
                error = core::error_t(code, std::move(what));
            }
        }
        void fail_unsupported() {
            if (!failed()) {
                std::pmr::string what{"unsupported ", resource};
                what.append(clause.data(), clause.size());
                what.append(" expression");
                error = core::error_t(core::error_code_t::unimplemented_yet, std::move(what));
            }
        }
    };

    bool check_arity(std::size_t operands, std::size_t expected, gen_ctx_t& ctx);
    void write_operand(std::stringstream& stream, const components::expressions::param_storage& param, gen_ctx_t& ctx);
    void write_call(std::stringstream& stream,
                    std::string_view function,
                    const std::pmr::vector<components::expressions::param_storage>& args,
                    bool distinct,
                    bool star,
                    gen_ctx_t& ctx);
    void write_named_call(std::stringstream& stream,
                          std::string_view function,
                          const std::pmr::vector<components::expressions::param_storage>& args,
                          std::size_t arity,
                          gen_ctx_t& ctx);
    void write_infix(std::stringstream& stream,
                     const std::pmr::vector<components::expressions::param_storage>& args,
                     std::string_view op,
                     gen_ctx_t& ctx);
    std::optional<components::types::complex_logical_type>
    operand_type(const components::expressions::param_storage& operand, gen_ctx_t& ctx);
    bool substring_bound(const components::expressions::param_storage& operand, int32_t minimum, const gen_ctx_t& ctx);
    bool check_pg_text_operand(const components::expressions::param_storage& operand,
                               std::string_view function,
                               gen_ctx_t& ctx);

    // False, with the refusal, when the backend does not put the operand's values in the engine's order:
    // ClickHouse compares a UUID by its last eight bytes first, the engine (and PostgreSQL) by its bytes.
    bool check_ordered_operand(const components::expressions::param_storage& operand, gen_ctx_t& ctx);

    void write_function(std::stringstream& stream,
                        const components::expressions::function_expression_t& call,
                        gen_ctx_t& ctx);
    void write_whitelisted_call(std::stringstream& stream,
                                std::string_view function,
                                const std::pmr::vector<components::expressions::param_storage>& args,
                                bool distinct,
                                bool star,
                                gen_ctx_t& ctx);
} // namespace sql_gen::detail
