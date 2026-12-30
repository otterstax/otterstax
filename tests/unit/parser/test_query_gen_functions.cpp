// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "otterbrix/parser/parser.hpp"
#include "otterbrix/query_generation/sql_query_generator.hpp"

#include <catch2/catch_all.hpp>

#include <components/compute/function.hpp>
#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_group.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <components/vector/vector_builders.hpp>

#include <array>
#include <cstdint>
#include <memory_resource>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using namespace components::expressions;
using namespace components::logical_plan;
using namespace components::types;

namespace {

    struct dialect_expectation_t {
        bool mysql{false};
        bool pg{false};
        bool ch{false};
    };

    sql_gen::statement_target_t table_target(backend_type_t backend) {
        sql_gen::statement_target_t target;
        if (backend == backend_type_t::PostgreSQL) {
            target.name.schema = "schema";
        } else {
            target.name.database = "db";
        }
        target.name.collection.t = "t";
        return target;
    }

    node_ptr make_select_expr(std::pmr::memory_resource* resource, expression_ptr expr) {
        qualified_name_t qn;
        qn.database = "db";
        qn.schema = "schema";
        qn.collection.t = "t";
        auto agg = make_node_aggregate(resource, qn);
        auto group = make_node_group(resource);
        group->append_expression(std::move(expr));
        agg->append_child(std::move(group));
        return agg;
    }

    param_storage add_text(std::pmr::memory_resource* resource, parameter_node_t& params, std::string_view text) {
        return param_storage{params.add_parameter(components::vector::make_scalar(resource, std::string{text}),
                                                  parameter_kind::literal)};
    }

    param_storage add_int(std::pmr::memory_resource* resource, parameter_node_t& params, int32_t v) {
        return param_storage{
            params.add_parameter(components::vector::make_scalar(resource, v), parameter_kind::literal)};
    }

    param_storage add_u8(std::pmr::memory_resource* resource, parameter_node_t& params, uint8_t v) {
        return param_storage{
            params.add_parameter(components::vector::make_scalar(resource, v), parameter_kind::literal)};
    }

    param_storage add_double(std::pmr::memory_resource* resource, parameter_node_t& params, double v) {
        return param_storage{
            params.add_parameter(components::vector::make_scalar(resource, v), parameter_kind::literal)};
    }

    param_storage add_bool(std::pmr::memory_resource* resource, parameter_node_t& params, bool v) {
        return param_storage{
            params.add_parameter(components::vector::make_scalar(resource, v), parameter_kind::literal)};
    }

    param_storage add_date(std::pmr::memory_resource* resource, parameter_node_t& params) {
        return param_storage{
            params.add_parameter(components::vector::make_scalar(resource, core::date::date_t{core::date::days{0}}),
                                 parameter_kind::literal)};
    }

    param_storage add_decimal(std::pmr::memory_resource* resource, parameter_node_t& params, std::int64_t unscaled) {
        const auto type = components::types::complex_logical_type::create_decimal(resource, 18, 4);
        REQUIRE_FALSE(type.has_error());
        return param_storage{params.add_parameter(components::vector::make_decimal(resource, type.value(), unscaled),
                                                  parameter_kind::literal)};
    }

    param_storage add_timestamp(std::pmr::memory_resource* resource, parameter_node_t& params, std::int64_t micros) {
        return param_storage{params.add_parameter(
            components::vector::make_scalar(resource, core::date::timestamp_t{core::date::microseconds{micros}}),
            parameter_kind::literal)};
    }

    param_storage add_timestamptz(std::pmr::memory_resource* resource, parameter_node_t& params, std::int64_t micros) {
        return param_storage{params.add_parameter(
            components::vector::make_scalar(resource, core::date::timestamptz_t{core::date::microseconds{micros}}),
            parameter_kind::literal)};
    }

    param_storage col_ref(std::pmr::memory_resource* resource, std::string_view col) {
        return param_storage{components::expressions::key_t{resource, col}};
    }

    function_expression_ptr
    make_fn(std::pmr::memory_resource* resource, std::string_view name, std::pmr::vector<param_storage> args) {
        return make_function_expression(resource,
                                        function_qualified_name_t{core::function_name_t{std::string{name}}},
                                        std::move(args));
    }

    aggregate_expression_ptr
    make_agg(std::pmr::memory_resource* resource, std::string_view name, const std::pmr::vector<param_storage>& args) {
        auto expr = make_aggregate_expression(resource,
                                              std::string{name},
                                              components::expressions::key_t{resource, std::string{name}});
        for (const auto& a : args) {
            expr->append_param(a);
        }
        return expr;
    }

    expression_ptr build_probe_expr(std::pmr::memory_resource* resource,
                                    parameter_node_t& params,
                                    std::string_view name,
                                    bool is_aggregate) {
        if (is_aggregate) {
            std::pmr::vector<param_storage> args{resource};
            if (name == "string_agg" || name == "covar_pop" || name == "covar_samp" || name == "corr" ||
                name.starts_with("regr_")) {
                args.push_back(col_ref(resource, "a"));
                args.push_back(col_ref(resource, "b"));
            } else {
                args.push_back(col_ref(resource, "a"));
            }
            return make_agg(resource, name, args);
        }

        std::pmr::vector<param_storage> args{resource};
        if (name == components::compute::like_match_name) {
            args.push_back(add_text(resource, params, "abc"));
            args.push_back(add_text(resource, params, "a%"));
            args.push_back(add_u8(resource, params, 1)); // glob flag
        } else if (name == components::compute::boolean_test_name) {
            args.push_back(add_bool(resource, params, true));
            args.push_back(
                add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_true)));
        } else if (name == "pi" || name == "random" || name == "random_normal" || name == "now" ||
                   name == "transaction_timestamp" || name == "statement_timestamp" || name == "clock_timestamp" ||
                   name == "timeofday" || name == "current_date" || name == "current_time" ||
                   name == "current_timestamp" || name == "localtime" || name == "localtimestamp" ||
                   name == "current_database" || name == "current_schema" || name == "current_connection" ||
                   name == "current_user" || name == "pg_client_encoding") {
            // 0-arg functions
        } else if (name == "length" || name == "char_length" || name == "character_length" || name == "octet_length" ||
                   name == "bit_length" || name == "upper" || name == "lower" || name == "initcap" || name == "btrim" ||
                   name == "ltrim" || name == "rtrim" || name == "reverse" || name == "ascii" || name == "unistr" ||
                   name == "md5" || name == "quote_literal" || name == "quote_nullable" || name == "quote_ident" ||
                   name == "parse_ident" || name == "concat" || name == "format") {
            args.push_back(add_text(resource, params, "abc"));
        } else if (name == "chr" || name == "to_hex" || name == "to_oct" || name == "to_bin" || name == "factorial" ||
                   name == "abs" || name == "sqrt" || name == "cbrt" || name == "ceil" || name == "ceiling" ||
                   name == "floor" || name == "round" || name == "trunc" || name == "sign" || name == "exp" ||
                   name == "ln" || name == "log10" || name == "log" || name == "degrees" || name == "radians" ||
                   name == "scale" || name == "min_scale" || name == "erf" || name == "erfc" || name == "gamma" ||
                   name == "lgamma" || name == "sin" || name == "cos" || name == "tan" || name == "cot" ||
                   name == "asin" || name == "acos" || name == "atan" || name == "sind" || name == "cosd" ||
                   name == "tand" || name == "cotd" || name == "asind" || name == "acosd" || name == "atand" ||
                   name == "sinh" || name == "cosh" || name == "tanh" || name == "asinh" || name == "acosh" ||
                   name == "atanh") {
            args.push_back(add_int(resource, params, 2));
        } else if (name == "substring" || name == "substr" || name == "repeat" || name == "left" || name == "right" ||
                   name == "lpad" || name == "rpad") {
            args.push_back(add_text(resource, params, "hello"));
            args.push_back(add_int(resource, params, 2));
        } else if (name == "replace" || name == "translate" || name == "regexp_replace") {
            args.push_back(add_text(resource, params, "hello"));
            args.push_back(add_text(resource, params, "l"));
            args.push_back(add_text(resource, params, "x"));
        } else if (name == "overlay") {
            args.push_back(add_text(resource, params, "hello"));
            args.push_back(add_text(resource, params, "XX"));
            args.push_back(add_int(resource, params, 2));
            args.push_back(add_int(resource, params, 2));
        } else if (name == "split_part") {
            args.push_back(add_text(resource, params, "a,b,c"));
            args.push_back(add_text(resource, params, ","));
            args.push_back(add_int(resource, params, 2));
        } else if (name == "position" || name == "strpos" || name == "starts_with" || name == "regexp_like" ||
                   name == "regexp_count" || name == "regexp_instr" || name == "regexp_substr" ||
                   name == "regexp_match" || name == "regexp_matches" || name == "regexp_split_to_array" ||
                   name == "regexp_split_to_table" || name == "string_to_array" || name == "string_to_table" ||
                   name == "concat_ws" || name == "textcat" || name == "to_date" || name == "to_number" ||
                   name == "to_timestamp" || name == "current_setting" || name == "format_type" ||
                   name == "has_schema_privilege" || name == "has_table_privilege" ||
                   name == "has_any_column_privilege" || name == "pg_get_expr") {
            args.push_back(add_text(resource, params, "a"));
            args.push_back(add_text(resource, params, "b"));
        } else if (name == "pow" || name == "power" || name == "mod" || name == "div" || name == "gcd" ||
                   name == "lcm" || name == "atan2" || name == "atan2d" || name == "generate_series" ||
                   name == components::compute::is_distinct_from_name || name == "array_append" ||
                   name == "array_cat" || name == "array_fill" || name == "array_length" || name == "array_lower" ||
                   name == "array_position" || name == "array_positions" || name == "array_prepend" ||
                   name == "array_remove" || name == "array_sample" || name == "array_to_string" ||
                   name == "array_upper" || name == "trim_array") {
            args.push_back(add_int(resource, params, 4));
            args.push_back(add_int(resource, params, 2));
        } else if (name == "width_bucket" || name == "overlaps") {
            args.push_back(add_int(resource, params, 1));
            args.push_back(add_int(resource, params, 2));
            args.push_back(add_int(resource, params, 3));
            args.push_back(add_int(resource, params, 4));
        } else if (name == "make_date" || name == "make_time") {
            args.push_back(add_int(resource, params, 2026));
            args.push_back(add_int(resource, params, 1));
            args.push_back(add_int(resource, params, 2));
        } else if (name == "make_timestamp" || name == "make_timestamptz") {
            for (int i = 0; i < 6; ++i) {
                args.push_back(add_int(resource, params, 1));
            }
        } else if (name == "date_part") {
            args.push_back(add_text(resource, params, "year"));
            args.push_back(add_date(resource, params));
        } else if (name == "to_char") {
            args.push_back(add_date(resource, params));
            args.push_back(add_text(resource, params, "YYYY"));
        } else if (name == "date_bin") {
            args.push_back(add_text(resource, params, "1 day"));
            args.push_back(add_date(resource, params));
            args.push_back(add_date(resource, params));
        } else if (name == "convert_tz" || name == "set_config" || name == "array_replace") {
            args.push_back(add_text(resource, params, "a"));
            args.push_back(add_text(resource, params, "b"));
            args.push_back(add_text(resource, params, "c"));
        } else if (name == "date_trunc" || name == "timezone" || name == "date_add" || name == "date_subtract") {
            args.push_back(add_text(resource, params, "day"));
            args.push_back(add_date(resource, params));
        } else {
            args.push_back(add_int(resource, params, 1));
        }
        return make_fn(resource, name, std::move(args));
    }

} // namespace

TEST_CASE("characterization: every builtin in DEFAULT_FUNCTIONS has an explicit dialect verdict") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    auto* resource = &arena;

    static const std::unordered_set<std::string_view> aggregates{
        "count",          "sum",       "min",       "max",        "avg",      "any_value",
        "bool_and",       "bool_or",   "every",     "bit_and",    "bit_or",   "bit_xor",
        "string_agg",     "array_agg", "var_pop",   "var_samp",   "variance", "stddev_pop",
        "stddev_samp",    "stddev",    "covar_pop", "covar_samp", "corr",     "regr_count",
        "regr_avgx",      "regr_avgy", "regr_sxx",  "regr_syy",   "regr_sxy", "regr_slope",
        "regr_intercept", "regr_r2"};

    static const std::unordered_map<std::string_view, dialect_expectation_t> matrix{
        // Aggregates (32)
        {"count", {true, true, true}},
        {"sum", {true, true, true}},
        {"min", {true, true, true}},
        {"max", {true, true, true}},
        {"avg", {true, true, true}},
        {"any_value", {false, false, false}},
        {"bool_and", {false, true, false}},
        {"bool_or", {false, true, false}},
        {"every", {false, true, false}},
        {"bit_and", {false, true, false}},
        {"bit_or", {false, true, false}},
        {"bit_xor", {false, true, false}},
        {"string_agg", {false, true, false}},
        {"array_agg", {false, true, false}},
        {"var_pop", {true, true, false}},
        {"var_samp", {true, true, false}},
        {"variance", {true, true, false}},
        {"stddev_pop", {true, true, false}},
        {"stddev_samp", {true, true, false}},
        {"stddev", {true, true, false}},
        {"covar_pop", {false, true, false}},
        {"covar_samp", {false, true, false}},
        {"corr", {false, true, false}},
        {"regr_count", {false, true, false}},
        {"regr_avgx", {false, true, false}},
        {"regr_avgy", {false, true, false}},
        {"regr_sxx", {false, true, false}},
        {"regr_syy", {false, true, false}},
        {"regr_sxy", {false, true, false}},
        {"regr_slope", {false, true, false}},
        {"regr_intercept", {false, true, false}},
        {"regr_r2", {false, true, false}},
        // String (54 + like_match)
        {"like_match", {true, true, true}},
        {"substring", {true, true, true}},
        {"substr", {true, true, true}},
        {"length", {true, true, true}},
        {"char_length", {true, true, true}},
        {"character_length", {true, true, true}},
        {"octet_length", {true, true, true}},
        {"bit_length", {true, true, true}},
        {"upper", {true, true, true}},
        {"lower", {true, true, true}},
        {"initcap", {false, false, false}},
        {"btrim", {true, true, false}},
        {"ltrim", {true, true, false}},
        {"rtrim", {true, true, false}},
        {"lpad", {false, true, false}},
        {"rpad", {false, true, false}},
        {"repeat", {true, true, false}},
        {"replace", {true, true, true}},
        {"reverse", {true, true, true}},
        {"translate", {false, true, false}},
        {"overlay", {false, true, false}},
        {"left", {true, true, true}},
        {"right", {true, true, true}},
        {"position", {false, true, true}},
        {"strpos", {false, true, true}},
        {"split_part", {false, true, false}},
        {"starts_with", {false, true, true}},
        {"ascii", {false, true, false}},
        {"chr", {false, true, false}},
        {"unistr", {false, false, false}},
        {"md5", {true, true, true}},
        {"to_hex", {false, true, false}},
        {"to_oct", {false, false, false}},
        {"to_bin", {false, false, false}},
        {"quote_literal", {false, true, false}},
        {"quote_nullable", {false, true, false}},
        {"quote_ident", {false, true, false}},
        {"regexp_replace", {false, true, false}},
        {"regexp_like", {false, true, false}},
        {"regexp_count", {false, true, false}},
        {"regexp_instr", {false, true, false}},
        {"regexp_substr", {false, true, false}},
        {"regexp_match", {false, true, false}},
        {"regexp_matches", {false, false, false}},
        {"regexp_split_to_array", {false, true, false}},
        {"regexp_split_to_table", {false, false, false}},
        {"string_to_array", {false, true, false}},
        {"string_to_table", {false, false, false}},
        {"concat", {true, true, false}},
        {"concat_ws", {true, true, false}},
        {"format", {false, true, false}},
        {"textcat", {true, true, true}},
        {"parse_ident", {false, true, false}},
        {"pg_client_encoding", {false, false, false}},
        // Math (54)
        {"abs", {true, true, true}},
        {"pow", {true, true, true}},
        {"sqrt", {true, true, true}},
        {"cbrt", {false, true, true}},
        {"factorial", {false, true, false}},
        {"power", {true, true, true}},
        {"ceil", {true, true, true}},
        {"ceiling", {true, true, true}},
        {"floor", {true, true, true}},
        {"round", {true, true, false}},
        {"trunc", {true, true, true}},
        {"sign", {true, true, false}},
        {"mod", {true, true, true}},
        {"div", {true, false, true}},
        {"exp", {true, true, true}},
        {"ln", {true, true, true}},
        {"log10", {true, true, true}},
        {"log", {true, true, true}},
        {"pi", {true, true, true}},
        {"degrees", {true, true, true}},
        {"radians", {true, true, true}},
        {"gcd", {false, true, false}},
        {"lcm", {false, true, false}},
        {"scale", {false, true, false}},
        {"min_scale", {false, true, false}},
        {"width_bucket", {false, true, false}},
        {"erf", {false, false, true}},
        {"erfc", {false, false, true}},
        {"gamma", {false, false, true}},
        {"lgamma", {false, false, true}},
        {"random", {false, false, false}},
        {"random_normal", {false, false, false}},
        {"sin", {true, true, true}},
        {"cos", {true, true, true}},
        {"tan", {true, true, true}},
        {"cot", {true, true, false}},
        {"asin", {true, true, true}},
        {"acos", {true, true, true}},
        {"atan", {true, true, true}},
        {"atan2", {true, true, true}},
        {"sind", {false, true, false}},
        {"cosd", {false, true, false}},
        {"tand", {false, true, false}},
        {"cotd", {false, true, false}},
        {"asind", {false, true, false}},
        {"acosd", {false, true, false}},
        {"atand", {false, true, false}},
        {"atan2d", {false, true, false}},
        {"sinh", {false, false, true}},
        {"cosh", {false, false, true}},
        {"tanh", {false, false, true}},
        {"asinh", {false, false, true}},
        {"acosh", {false, false, true}},
        {"atanh", {false, false, true}},
        // Datetime (29 unique names)
        {"convert_tz", {false, false, false}},
        {"timezone", {false, false, false}},
        {"date_trunc", {false, false, false}},
        {"date_part", {false, true, false}},
        {"now", {false, false, false}},
        {"transaction_timestamp", {false, false, false}},
        {"statement_timestamp", {false, false, false}},
        {"clock_timestamp", {false, false, false}},
        {"timeofday", {false, false, false}},
        {"current_date", {false, false, false}},
        {"current_time", {false, false, false}},
        {"current_timestamp", {false, false, false}},
        {"localtime", {false, false, false}},
        {"localtimestamp", {false, false, false}},
        {"make_date", {false, true, false}},
        {"make_time", {false, true, false}},
        {"make_timestamp", {false, true, false}},
        {"make_timestamptz", {false, false, false}},
        {"make_interval", {false, true, false}},
        {"to_timestamp", {false, false, false}},
        {"age", {false, false, false}},
        {"date_add", {false, false, false}},
        {"date_subtract", {false, false, false}},
        {"date_bin", {false, true, false}},
        {"isfinite", {false, true, false}},
        {"justify_days", {false, true, false}},
        {"justify_hours", {false, true, false}},
        {"justify_interval", {false, true, false}},
        {"overlaps", {false, true, false}},
        // Formatting & catalog/session (14 unique names incl. privileges)
        {"format_type", {false, false, false}},
        {"to_char", {false, true, false}},
        {"to_date", {false, true, false}},
        {"to_number", {false, false, false}},
        {"current_database", {false, false, false}},
        {"current_schema", {false, false, false}},
        {"current_connection", {false, false, false}},
        {"current_setting", {false, false, false}},
        {"set_config", {false, false, false}},
        {"current_user", {false, false, false}},
        {"has_schema_privilege", {false, false, false}},
        {"has_table_privilege", {false, false, false}},
        {"has_any_column_privilege", {false, false, false}},
        {"pg_get_expr", {false, false, false}},
        // Engine catalog & state (31): they read otterbrix's own catalog, all but pg_size_pretty
        {"pg_typeof", {false, false, false}},
        {"regclassin", {false, false, false}},
        {"regclassout", {false, false, false}},
        {"regtypein", {false, false, false}},
        {"regtypeout", {false, false, false}},
        {"regnamespacein", {false, false, false}},
        {"regnamespaceout", {false, false, false}},
        {"regrolein", {false, false, false}},
        {"regroleout", {false, false, false}},
        {"regprocin", {false, false, false}},
        {"regprocout", {false, false, false}},
        {"regprocedurein", {false, false, false}},
        {"regprocedureout", {false, false, false}},
        {"to_regclass", {false, false, false}},
        {"to_regtype", {false, false, false}},
        {"to_regnamespace", {false, false, false}},
        {"to_regrole", {false, false, false}},
        {"to_regproc", {false, false, false}},
        {"to_regprocedure", {false, false, false}},
        {"pg_get_constraintdef", {false, false, false}},
        {"pg_get_indexdef", {false, false, false}},
        {"pg_get_viewdef", {false, false, false}},
        {"pg_current_xact_id", {false, false, false}},
        {"txid_current", {false, false, false}},
        {"pg_relation_size", {false, false, false}},
        {"pg_table_size", {false, false, false}},
        {"pg_indexes_size", {false, false, false}},
        {"pg_total_relation_size", {false, false, false}},
        {"pg_stat_get_live_tuples", {false, false, false}},
        {"pg_stat_get_dead_tuples", {false, false, false}},
        {"pg_size_pretty", {false, true, false}},
        // Array (23)
        {"generate_series", {false, false, false}},
        {"array_append", {false, true, true}},
        {"array_cat", {false, true, true}},
        {"array_dims", {false, true, false}},
        {"array_fill", {false, true, false}},
        {"array_length", {false, true, false}},
        {"array_lower", {false, true, false}},
        {"array_ndims", {false, true, false}},
        {"array_position", {false, true, false}},
        {"array_positions", {false, true, false}},
        {"array_prepend", {false, true, true}},
        {"array_remove", {false, true, false}},
        {"array_replace", {false, true, false}},
        {"array_reverse", {false, false, true}},
        {"array_sample", {false, false, false}},
        {"array_shuffle", {false, false, false}},
        {"array_sort", {false, false, false}},
        {"array_to_string", {false, true, false}},
        {"array_upper", {false, true, false}},
        {"cardinality", {false, true, true}},
        {"trim_array", {false, true, false}},
        {"unnest", {false, false, false}},
        {"array_construct", {false, true, true}},
        // Comparison (4)
        {"boolean_test", {true, true, true}},
        {"num_nonnulls", {false, true, false}},
        {"num_nulls", {false, true, false}},
        {"is_distinct_from", {true, true, false}},
        // Enum (3)
        {"enum_first", {false, true, false}},
        {"enum_last", {false, true, false}},
        {"enum_range", {false, true, false}},
        // UUID (5): the engine's own
        {"gen_random_uuid", {false, false, false}},
        {"uuidv4", {false, false, false}},
        {"uuidv7", {false, false, false}},
        {"uuid_extract_version", {false, false, false}},
        {"uuid_extract_timestamp", {false, false, false}},
    };

    std::set<std::string_view> unique_builtins;
    for (const auto& [name, uid] : components::compute::DEFAULT_FUNCTIONS) {
        unique_builtins.insert(name);
    }

    for (const auto name : unique_builtins) {
        INFO("builtin missing from characterization matrix: " << name);
        REQUIRE(matrix.contains(name));
    }
    REQUIRE(matrix.size() == unique_builtins.size());

    sql_gen::generation_options_t opts;
    opts.validated = true;

    for (const auto name : unique_builtins) {
        const auto expected = matrix.at(name);
        parameter_node_t params{resource};
        auto expr = build_probe_expr(resource, params, name, aggregates.contains(name));
        auto plan = make_select_expr(resource, std::move(expr));

        const std::array<std::pair<backend_type_t, bool>, 3> checks{{
            {backend_type_t::MySQL, expected.mysql},
            {backend_type_t::PostgreSQL, expected.pg},
            {backend_type_t::ClickHouse, expected.ch},
        }};

        for (const auto& [backend, should_generate] : checks) {
            CAPTURE(name, static_cast<int>(backend), should_generate);
            auto res =
                sql_gen::generate_query(plan, &params.parameters(), backend, table_target(backend), resource, opts);
            if (should_generate) {
                CHECK_FALSE(res.has_error());
                if (!res.has_error()) {
                    CHECK_FALSE(res.value().empty());
                }
            } else {
                REQUIRE(res.has_error());
                CHECK(res.error().type == core::error_code_t::unimplemented_yet);
            }
        }
    }
}

TEST_CASE("characterization: dialect rewrites and semantic guards for otterbrix functions") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    auto* resource = &arena;
    sql_gen::generation_options_t opts;
    opts.validated = true;

    auto gen = [&](expression_ptr expr, parameter_node_t& params, backend_type_t backend) {
        return sql_gen::generate_query(make_select_expr(resource, std::move(expr)),
                                       &params.parameters(),
                                       backend,
                                       table_target(backend),
                                       resource,
                                       opts);
    };

    SECTION("an extreme of UUID values needs the engine's order") {
        parameter_node_t params{resource};
        const complex_logical_type uuid_type{logical_type::UUID};
        const auto value = params.add_parameter(
            components::vector::make_scalar(resource, uuid_type, absl::MakeUint128(1, 2)), parameter_kind::literal);
        const std::pmr::vector<param_storage> args({param_storage{value}, param_storage{value}}, resource);
        for (const char* name : {"min", "max"}) {
            for (auto backend : {backend_type_t::PostgreSQL, backend_type_t::ClickHouse}) {
                const std::pmr::vector<param_storage> one({param_storage{value}}, resource);
                CHECK(gen(make_agg(resource, name, one), params, backend).error().type ==
                      core::error_code_t::unimplemented_yet);
            }
        }
        CHECK(gen(make_fn(resource, "greatest", args), params, backend_type_t::ClickHouse).has_error());
        CHECK(gen(make_agg(resource, "count", {{param_storage{value}}, resource}), params, backend_type_t::ClickHouse)
                  .value() == "SELECT COUNT(toUUID('00000000-0000-0001-0000-000000000002')) AS `count` FROM `db`.`t`;");
    }

    SECTION("btrim / ltrim / rtrim: 1-arg vs 2-arg semantics") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> one{resource};
        one.push_back(add_text(resource, params, " hi "));
        auto btrim1 = make_fn(resource, "btrim", one);

        CHECK(gen(btrim1, params, backend_type_t::PostgreSQL).value() == "SELECT BTRIM(' hi ') FROM \"schema\".\"t\";");
        CHECK(gen(btrim1, params, backend_type_t::MySQL).value() == "SELECT TRIM(' hi ') FROM `db`.`t`;");
        CHECK(gen(btrim1, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> two{resource};
        two.push_back(add_text(resource, params, "xyhixy"));
        two.push_back(add_text(resource, params, "xy"));
        auto btrim2 = make_fn(resource, "btrim", two);

        CHECK(gen(btrim2, params, backend_type_t::PostgreSQL).value() ==
              "SELECT BTRIM('xyhixy', 'xy') FROM \"schema\".\"t\";");
        CHECK(gen(btrim2, params, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(btrim2, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);
    }

    SECTION("concat skips NULLs on PG and MySQL (CONCAT_WS), refuses ClickHouse") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> args{resource};
        args.push_back(add_text(resource, params, "a"));
        args.push_back(add_text(resource, params, "b"));
        auto fn = make_fn(resource, "concat", args);

        CHECK(gen(fn, params, backend_type_t::PostgreSQL).value() == "SELECT CONCAT('a', 'b') FROM \"schema\".\"t\";");
        CHECK(gen(fn, params, backend_type_t::MySQL).value() == "SELECT CONCAT_WS('', 'a', 'b') FROM `db`.`t`;");
        CHECK(gen(fn, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);
    }

    SECTION("md5 and bit_length ClickHouse rewrites") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> args{resource};
        args.push_back(add_text(resource, params, "abc"));

        auto md5_fn = make_fn(resource, "md5", args);
        CHECK(gen(md5_fn, params, backend_type_t::PostgreSQL).value() == "SELECT MD5('abc') FROM \"schema\".\"t\";");
        CHECK(gen(md5_fn, params, backend_type_t::MySQL).value() == "SELECT MD5('abc') FROM `db`.`t`;");
        CHECK(gen(md5_fn, params, backend_type_t::ClickHouse).value() ==
              "SELECT lower(hex(MD5('abc'))) FROM `db`.`t`;");

        auto bitlen_fn = make_fn(resource, "bit_length", args);
        CHECK(gen(bitlen_fn, params, backend_type_t::ClickHouse).value() ==
              "SELECT (length('abc') * 8) FROM `db`.`t`;");
    }

    SECTION("left/right reject negative count on MySQL") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> args{resource};
        args.push_back(add_text(resource, params, "hello"));
        args.push_back(add_int(resource, params, -2));
        auto fn = make_fn(resource, "left", args);

        CHECK(gen(fn, params, backend_type_t::PostgreSQL).value() == "SELECT LEFT('hello', -2) FROM \"schema\".\"t\";");
        CHECK(gen(fn, params, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(fn, params, backend_type_t::ClickHouse).value() == "SELECT leftUTF8('hello', -2) FROM `db`.`t`;");
        auto right_neg = make_fn(resource, "right", args);
        CHECK(gen(right_neg, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);
    }

    SECTION("round rejects DOUBLE everywhere (half-away-from-zero vs ties-to-even)") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> args{resource};
        args.push_back(add_double(resource, params, 2.5));
        auto fn = make_fn(resource, "round", args);

        CHECK(gen(fn, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(fn, params, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(fn, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);
    }

    SECTION("trunc, log, mod, div dialect rewrites and guards") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> one_d{resource};
        one_d.push_back(add_double(resource, params, 3.75));
        auto trunc1 = make_fn(resource, "trunc", one_d);
        CHECK(gen(trunc1, params, backend_type_t::PostgreSQL).value() == "SELECT TRUNC(3.75e0) FROM \"schema\".\"t\";");
        CHECK(gen(trunc1, params, backend_type_t::MySQL).value() == "SELECT TRUNCATE(3.75e0, 0) FROM `db`.`t`;");
        CHECK(gen(trunc1, params, backend_type_t::ClickHouse).value() == "SELECT trunc(3.75e0) FROM `db`.`t`;");

        std::pmr::vector<param_storage> two_d{resource};
        two_d.push_back(add_double(resource, params, 2.0));
        two_d.push_back(add_double(resource, params, 8.0));
        auto log2_fn = make_fn(resource, "log", two_d);
        CHECK(gen(log2_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (LN(8e0) / LN(2e0)) FROM \"schema\".\"t\";");
        CHECK(gen(log2_fn, params, backend_type_t::MySQL).value() == "SELECT LOG(2e0, 8e0) FROM `db`.`t`;");
        CHECK(gen(log2_fn, params, backend_type_t::ClickHouse).value() == "SELECT (ln(8e0) / ln(2e0)) FROM `db`.`t`;");

        auto div_d = make_fn(resource, "div", two_d);
        CHECK(gen(div_d, params, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(div_d, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> two_i{resource};
        two_i.push_back(add_int(resource, params, 7));
        two_i.push_back(add_int(resource, params, 2));
        auto div_i = make_fn(resource, "div", two_i);
        CHECK(gen(div_i, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(div_i, params, backend_type_t::MySQL).value() == "SELECT (7 DIV 2) FROM `db`.`t`;");
        CHECK(gen(div_i, params, backend_type_t::ClickHouse).value() == "SELECT intDiv(7, 2) FROM `db`.`t`;");
    }

    SECTION("variance and stddev map to VAR_SAMP / STDDEV_SAMP on MySQL") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> args{resource};
        args.push_back(col_ref(resource, "x"));

        auto var_fn = make_agg(resource, "variance", args);
        CHECK(gen(var_fn, params, backend_type_t::MySQL).value() ==
              "SELECT VAR_SAMP(`x`) AS `variance` FROM `db`.`t`;");
        CHECK(gen(var_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT VARIANCE(\"x\") AS \"variance\" FROM \"schema\".\"t\";");

        auto sd_fn = make_agg(resource, "stddev", args);
        CHECK(gen(sd_fn, params, backend_type_t::MySQL).value() ==
              "SELECT STDDEV_SAMP(`x`) AS `stddev` FROM `db`.`t`;");
        CHECK(gen(sd_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT STDDEV(\"x\") AS \"stddev\" FROM \"schema\".\"t\";");
    }

    SECTION("boolean_test, is_distinct_from, overlay, overlaps, array_prepend") {
        parameter_node_t params{resource};
        std::pmr::vector<param_storage> bt_args{resource};
        bt_args.push_back(col_ref(resource, "flag"));
        bt_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_not_true)));
        auto bt = make_fn(resource, components::compute::boolean_test_name, bt_args);
        CHECK(gen(bt, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (\"flag\" IS NOT TRUE) FROM \"schema\".\"t\";");
        CHECK(gen(bt, params, backend_type_t::MySQL).value() == "SELECT (`flag` IS NOT TRUE) FROM `db`.`t`;");
        CHECK(gen(bt, params, backend_type_t::ClickHouse).value() ==
              "SELECT ((`flag`) IS NULL OR (`flag`) = 0) FROM `db`.`t`;");

        std::pmr::vector<param_storage> idf_args{resource};
        idf_args.push_back(col_ref(resource, "a"));
        idf_args.push_back(col_ref(resource, "b"));
        auto idf = make_fn(resource, components::compute::is_distinct_from_name, idf_args);
        CHECK(gen(idf, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (\"a\" IS DISTINCT FROM \"b\") FROM \"schema\".\"t\";");
        CHECK(gen(idf, params, backend_type_t::MySQL).value() == "SELECT (NOT (`a` <=> `b`)) FROM `db`.`t`;");
        CHECK(gen(idf, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> ov_args{resource};
        ov_args.push_back(add_text(resource, params, "hello"));
        ov_args.push_back(add_text(resource, params, "XX"));
        ov_args.push_back(add_int(resource, params, 2));
        ov_args.push_back(add_int(resource, params, 2));
        auto ov = make_fn(resource, "overlay", ov_args);
        CHECK(gen(ov, params, backend_type_t::PostgreSQL).value() ==
              "SELECT OVERLAY('hello' PLACING 'XX' FROM 2 FOR 2) FROM \"schema\".\"t\";");

        std::pmr::vector<param_storage> ap_args{resource};
        ap_args.push_back(add_int(resource, params, 1));
        ap_args.push_back(col_ref(resource, "arr"));
        auto ap = make_fn(resource, "array_prepend", ap_args);
        CHECK(gen(ap, params, backend_type_t::PostgreSQL).value() ==
              "SELECT ARRAY_PREPEND(1, \"arr\") FROM \"schema\".\"t\";");
        CHECK(gen(ap, params, backend_type_t::ClickHouse).value() == "SELECT arrayPushFront(`arr`, 1) FROM `db`.`t`;");
    }

    SECTION("round by operand type: DECIMAL pushes on PostgreSQL and integer digits are refused") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> dec1{resource};
        dec1.push_back(add_decimal(resource, params, 1234567)); // 123.4567
        auto round_dec = make_fn(resource, "round", dec1);
        CHECK(gen(round_dec, params, backend_type_t::PostgreSQL).value() ==
              "SELECT ROUND(123.4567) FROM \"schema\".\"t\";");
        CHECK(gen(round_dec, params, backend_type_t::MySQL).value() == "SELECT ROUND(123.4567) FROM `db`.`t`;");

        std::pmr::vector<param_storage> dec2{resource};
        dec2.push_back(add_decimal(resource, params, 1234567));
        dec2.push_back(add_int(resource, params, 1));
        auto round_dec1 = make_fn(resource, "round", dec2);
        CHECK(gen(round_dec1, params, backend_type_t::PostgreSQL).value() ==
              "SELECT ROUND(123.4567, 1) FROM \"schema\".\"t\";");
        CHECK(gen(round_dec1, params, backend_type_t::MySQL).value() == "SELECT ROUND(123.4567, 1) FROM `db`.`t`;");

        std::pmr::vector<param_storage> int2{resource};
        int2.push_back(add_int(resource, params, 4));
        int2.push_back(add_int(resource, params, 1));
        auto round_int1 = make_fn(resource, "round", int2);
        // NOTE: PostgreSQL refuses integer digits (its round(numeric, int) takes a numeric first
        // operand) — no identity push of an exact integer; MySQL rounds an integer and is pushed.
        CHECK(gen(round_int1, params, backend_type_t::PostgreSQL).error().type ==
              core::error_code_t::unimplemented_yet);
        CHECK(gen(round_int1, params, backend_type_t::MySQL).value() == "SELECT ROUND(4, 1) FROM `db`.`t`;");

        // Control: the 1-arg integer form (the matrix pins only push, not its SQL).
        std::pmr::vector<param_storage> int1{resource};
        int1.push_back(add_int(resource, params, 4));
        auto round_int = make_fn(resource, "round", int1);
        CHECK(gen(round_int, params, backend_type_t::PostgreSQL).value() == "SELECT ROUND(4) FROM \"schema\".\"t\";");
    }

    SECTION("trunc by operand type: DECIMAL digits on every dialect and DOUBLE digits refused on PostgreSQL") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> dec{resource};
        dec.push_back(add_decimal(resource, params, 1234567)); // 123.4567
        dec.push_back(add_int(resource, params, 1));
        auto trunc_dec = make_fn(resource, "trunc", dec);
        CHECK(gen(trunc_dec, params, backend_type_t::PostgreSQL).value() ==
              "SELECT TRUNC(123.4567, 1) FROM \"schema\".\"t\";");
        // NOTE: MySQL and ClickHouse check no operand type here; the decimal literal is exact
        // text on MySQL and toDecimal128 on ClickHouse (a bare decimal literal is Float64 there).
        CHECK(gen(trunc_dec, params, backend_type_t::MySQL).value() == "SELECT TRUNCATE(123.4567, 1) FROM `db`.`t`;");
        CHECK(gen(trunc_dec, params, backend_type_t::ClickHouse).value() ==
              "SELECT trunc(toDecimal128('123.4567', 4), 1) FROM `db`.`t`;");

        std::pmr::vector<param_storage> dbl{resource};
        dbl.push_back(add_double(resource, params, 3.5));
        dbl.push_back(add_int(resource, params, 1));
        auto trunc_dbl = make_fn(resource, "trunc", dbl);
        CHECK(gen(trunc_dbl, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::unimplemented_yet);
        // NOTE: the same call pushes on MySQL and ClickHouse — the DECIMAL guard is PostgreSQL's own.
        CHECK(gen(trunc_dbl, params, backend_type_t::MySQL).value() == "SELECT TRUNCATE(3.5e0, 1) FROM `db`.`t`;");
        CHECK(gen(trunc_dbl, params, backend_type_t::ClickHouse).value() == "SELECT trunc(3.5e0, 1) FROM `db`.`t`;");
    }

    SECTION("mod with DOUBLE operands refused on PostgreSQL and pushed on MySQL and ClickHouse") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> dbl{resource};
        dbl.push_back(add_double(resource, params, 7.5));
        dbl.push_back(add_double(resource, params, 2.0));
        auto mod_dbl = make_fn(resource, "mod", dbl);
        // NOTE: the guard runs on the validated tree (every test here is validated).
        CHECK(gen(mod_dbl, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(mod_dbl, params, backend_type_t::MySQL).value() == "SELECT MOD(7.5e0, 2e0) FROM `db`.`t`;");
        CHECK(gen(mod_dbl, params, backend_type_t::ClickHouse).value() == "SELECT modulo(7.5e0, 2e0) FROM `db`.`t`;");

        // Control: the integer form (the matrix pins only push, not its SQL).
        std::pmr::vector<param_storage> int_args{resource};
        int_args.push_back(add_int(resource, params, 7));
        int_args.push_back(add_int(resource, params, 2));
        auto mod_int = make_fn(resource, "mod", int_args);
        CHECK(gen(mod_int, params, backend_type_t::PostgreSQL).value() == "SELECT MOD(7, 2) FROM \"schema\".\"t\";");
        CHECK(gen(mod_int, params, backend_type_t::MySQL).value() == "SELECT MOD(7, 2) FROM `db`.`t`;");
        CHECK(gen(mod_int, params, backend_type_t::ClickHouse).value() == "SELECT modulo(7, 2) FROM `db`.`t`;");
    }

    SECTION("timezone guards on PostgreSQL: timestamptz value refused and timestamp pushed") {
        parameter_node_t params{resource};
        // 2000-01-01 01:00:00.5 (the engine's epoch).
        const std::int64_t micros = 3600LL * 1000000 + 500000;

        std::pmr::vector<param_storage> part_tz{resource};
        part_tz.push_back(add_text(resource, params, "year"));
        part_tz.push_back(add_timestamptz(resource, params, micros));
        auto part_tz_fn = make_fn(resource, "date_part", part_tz);
        CHECK(gen(part_tz_fn, params, backend_type_t::PostgreSQL).error().type ==
              core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> part_ts{resource};
        part_ts.push_back(add_text(resource, params, "year"));
        part_ts.push_back(add_timestamp(resource, params, micros));
        auto part_ts_fn = make_fn(resource, "date_part", part_ts);
        CHECK(gen(part_ts_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT DATE_PART('year', TIMESTAMP '2000-01-01 01:00:00.5') FROM \"schema\".\"t\";");

        // The guard refuses an operand whose type the tree states nowhere: a bare column
        // reference carries no position and no column map types it in this plan.
        std::pmr::vector<param_storage> part_col{resource};
        part_col.push_back(add_text(resource, params, "year"));
        part_col.push_back(col_ref(resource, "ts"));
        auto part_col_fn = make_fn(resource, "date_part", part_col);
        CHECK(gen(part_col_fn, params, backend_type_t::PostgreSQL).error().type ==
              core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> char_tz{resource};
        char_tz.push_back(add_timestamptz(resource, params, micros));
        char_tz.push_back(add_text(resource, params, "YYYY"));
        auto char_tz_fn = make_fn(resource, "to_char", char_tz);
        CHECK(gen(char_tz_fn, params, backend_type_t::PostgreSQL).error().type ==
              core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> char_ts{resource};
        char_ts.push_back(add_timestamp(resource, params, micros));
        char_ts.push_back(add_text(resource, params, "YYYY"));
        auto char_ts_fn = make_fn(resource, "to_char", char_ts);
        CHECK(gen(char_ts_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT TO_CHAR(TIMESTAMP '2000-01-01 01:00:00.5', 'YYYY') FROM \"schema\".\"t\";");

        std::pmr::vector<param_storage> bin_tz{resource};
        bin_tz.push_back(add_text(resource, params, "1 day"));
        bin_tz.push_back(add_timestamptz(resource, params, micros));
        bin_tz.push_back(add_timestamp(resource, params, micros));
        auto bin_tz_fn = make_fn(resource, "date_bin", bin_tz);
        CHECK(gen(bin_tz_fn, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> bin_tz_origin{resource};
        bin_tz_origin.push_back(add_text(resource, params, "1 day"));
        bin_tz_origin.push_back(add_timestamp(resource, params, micros));
        bin_tz_origin.push_back(add_timestamptz(resource, params, micros));
        auto bin_tz_origin_fn = make_fn(resource, "date_bin", bin_tz_origin);
        CHECK(gen(bin_tz_origin_fn, params, backend_type_t::PostgreSQL).error().type ==
              core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> bin_ts{resource};
        bin_ts.push_back(add_text(resource, params, "1 day"));
        bin_ts.push_back(add_timestamp(resource, params, micros));
        bin_ts.push_back(add_timestamp(resource, params, micros));
        auto bin_ts_fn = make_fn(resource, "date_bin", bin_ts);
        CHECK(gen(bin_ts_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT DATE_BIN('1 day', TIMESTAMP '2000-01-01 01:00:00.5', "
              "TIMESTAMP '2000-01-01 01:00:00.5') FROM \"schema\".\"t\";");
    }

    SECTION("boolean_test the other five modes on PostgreSQL and MySQL") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> true_args{resource};
        true_args.push_back(col_ref(resource, "flag"));
        true_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_true)));
        auto is_true_fn = make_fn(resource, components::compute::boolean_test_name, true_args);
        CHECK(gen(is_true_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (\"flag\" IS TRUE) FROM \"schema\".\"t\";");
        CHECK(gen(is_true_fn, params, backend_type_t::MySQL).value() == "SELECT (`flag` IS TRUE) FROM `db`.`t`;");

        std::pmr::vector<param_storage> false_args{resource};
        false_args.push_back(col_ref(resource, "flag"));
        false_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_false)));
        auto is_false_fn = make_fn(resource, components::compute::boolean_test_name, false_args);
        CHECK(gen(is_false_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (\"flag\" IS FALSE) FROM \"schema\".\"t\";");
        CHECK(gen(is_false_fn, params, backend_type_t::MySQL).value() == "SELECT (`flag` IS FALSE) FROM `db`.`t`;");

        std::pmr::vector<param_storage> unknown_args{resource};
        unknown_args.push_back(col_ref(resource, "flag"));
        unknown_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_unknown)));
        auto is_unknown_fn = make_fn(resource, components::compute::boolean_test_name, unknown_args);
        CHECK(gen(is_unknown_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (\"flag\" IS UNKNOWN) FROM \"schema\".\"t\";");
        CHECK(gen(is_unknown_fn, params, backend_type_t::MySQL).value() == "SELECT (`flag` IS UNKNOWN) FROM `db`.`t`;");

        std::pmr::vector<param_storage> nf_args{resource};
        nf_args.push_back(col_ref(resource, "flag"));
        nf_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_not_false)));
        auto is_not_false_fn = make_fn(resource, components::compute::boolean_test_name, nf_args);
        CHECK(gen(is_not_false_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (\"flag\" IS NOT FALSE) FROM \"schema\".\"t\";");
        CHECK(gen(is_not_false_fn, params, backend_type_t::MySQL).value() ==
              "SELECT (`flag` IS NOT FALSE) FROM `db`.`t`;");

        std::pmr::vector<param_storage> nu_args{resource};
        nu_args.push_back(col_ref(resource, "flag"));
        nu_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_not_unknown)));
        auto is_not_unknown_fn = make_fn(resource, components::compute::boolean_test_name, nu_args);
        CHECK(gen(is_not_unknown_fn, params, backend_type_t::PostgreSQL).value() ==
              "SELECT (\"flag\" IS NOT UNKNOWN) FROM \"schema\".\"t\";");
        CHECK(gen(is_not_unknown_fn, params, backend_type_t::MySQL).value() ==
              "SELECT (`flag` IS NOT UNKNOWN) FROM `db`.`t`;");
    }

    SECTION("boolean_test the other five modes rewritten for ClickHouse") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> true_args{resource};
        true_args.push_back(col_ref(resource, "flag"));
        true_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_true)));
        auto is_true_fn = make_fn(resource, components::compute::boolean_test_name, true_args);
        CHECK(gen(is_true_fn, params, backend_type_t::ClickHouse).value() ==
              "SELECT ((`flag`) IS NOT NULL AND (`flag`) != 0) FROM `db`.`t`;");

        std::pmr::vector<param_storage> false_args{resource};
        false_args.push_back(col_ref(resource, "flag"));
        false_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_false)));
        auto is_false_fn = make_fn(resource, components::compute::boolean_test_name, false_args);
        CHECK(gen(is_false_fn, params, backend_type_t::ClickHouse).value() ==
              "SELECT ((`flag`) IS NOT NULL AND (`flag`) = 0) FROM `db`.`t`;");

        std::pmr::vector<param_storage> nf_args{resource};
        nf_args.push_back(col_ref(resource, "flag"));
        nf_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_not_false)));
        auto is_not_false_fn = make_fn(resource, components::compute::boolean_test_name, nf_args);
        CHECK(gen(is_not_false_fn, params, backend_type_t::ClickHouse).value() ==
              "SELECT ((`flag`) IS NULL OR (`flag`) != 0) FROM `db`.`t`;");

        std::pmr::vector<param_storage> unknown_args{resource};
        unknown_args.push_back(col_ref(resource, "flag"));
        unknown_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_unknown)));
        auto is_unknown_fn = make_fn(resource, components::compute::boolean_test_name, unknown_args);
        CHECK(gen(is_unknown_fn, params, backend_type_t::ClickHouse).value() ==
              "SELECT ((`flag`) IS NULL) FROM `db`.`t`;");

        std::pmr::vector<param_storage> nu_args{resource};
        nu_args.push_back(col_ref(resource, "flag"));
        nu_args.push_back(
            add_u8(resource, params, static_cast<uint8_t>(components::compute::boolean_test_t::is_not_unknown)));
        auto is_not_unknown_fn = make_fn(resource, components::compute::boolean_test_name, nu_args);
        CHECK(gen(is_not_unknown_fn, params, backend_type_t::ClickHouse).value() ==
              "SELECT ((`flag`) IS NOT NULL) FROM `db`.`t`;");
    }

    SECTION("array_construct per dialect: the ARRAY literal and the empty refusal") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> args{resource};
        args.push_back(add_int(resource, params, 1));
        args.push_back(add_int(resource, params, 2));
        auto arr = make_fn(resource, "array_construct", args);
        CHECK(gen(arr, params, backend_type_t::PostgreSQL).value() == "SELECT ARRAY[1, 2] FROM \"schema\".\"t\";");
        CHECK(gen(arr, params, backend_type_t::ClickHouse).value() == "SELECT [1, 2] FROM `db`.`t`;");
        CHECK(gen(arr, params, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);

        std::pmr::vector<param_storage> texts{resource};
        texts.push_back(add_text(resource, params, "a"));
        texts.push_back(add_text(resource, params, "b"));
        auto arr_text = make_fn(resource, "array_construct", texts);
        CHECK(gen(arr_text, params, backend_type_t::PostgreSQL).value() ==
              "SELECT ARRAY['a', 'b'] FROM \"schema\".\"t\";");
        CHECK(gen(arr_text, params, backend_type_t::ClickHouse).value() == "SELECT ['a', 'b'] FROM `db`.`t`;");

        // NOTE: an elementless constructor is refused where the literal itself is spelled.
        std::pmr::vector<param_storage> none{resource};
        auto arr_empty = make_fn(resource, "array_construct", none);
        CHECK(gen(arr_empty, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(arr_empty, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(arr_empty, params, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);
    }

    SECTION("overlaps on PostgreSQL: the OVERLAPS operator and refusals elsewhere") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> ints{resource};
        ints.push_back(add_int(resource, params, 1));
        ints.push_back(add_int(resource, params, 2));
        ints.push_back(add_int(resource, params, 3));
        ints.push_back(add_int(resource, params, 4));
        auto ov_int = make_fn(resource, "overlaps", ints);
        CHECK(gen(ov_int, params, backend_type_t::PostgreSQL).value() ==
              "SELECT ((1, 2) OVERLAPS (3, 4)) FROM \"schema\".\"t\";");
        CHECK(gen(ov_int, params, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(ov_int, params, backend_type_t::ClickHouse).error().type == core::error_code_t::unimplemented_yet);

        // NOTE: the generator writes the same operator for a start/len pair — it does not
        // distinguish (start and end) from (start and length); the operands are literals.
        auto date_days = [&](std::int32_t d) {
            return param_storage{
                params.add_parameter(components::vector::make_scalar(resource, core::date::date_t{core::date::days{d}}),
                                     parameter_kind::literal)};
        };
        std::pmr::vector<param_storage> dates{resource};
        dates.push_back(date_days(0)); // DATE '2000-01-01'
        dates.push_back(date_days(2)); // DATE '2000-01-03'
        dates.push_back(date_days(1)); // DATE '2000-01-02'
        dates.push_back(date_days(3)); // DATE '2000-01-04'
        auto ov_dates = make_fn(resource, "overlaps", dates);
        CHECK(gen(ov_dates, params, backend_type_t::PostgreSQL).value() ==
              "SELECT ((DATE '2000-01-01', DATE '2000-01-03') OVERLAPS (DATE '2000-01-02', DATE '2000-01-04')) "
              "FROM \"schema\".\"t\";");

        // NOTE: PostgreSQL's (start, interval) spelling has no form here: a three-operand call
        // is a malformed plan before any dialect check.
        std::pmr::vector<param_storage> three{resource};
        three.push_back(date_days(0));
        three.push_back(date_days(2));
        three.push_back(date_days(1));
        auto ov_three = make_fn(resource, "overlaps", three);
        CHECK(gen(ov_three, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::invalid_parameter);
    }

    SECTION("PostgreSQL refuses top-level LIST-typed projections until pg_to_chunk reads arrays as LIST") {
        parameter_node_t params{resource};

        std::pmr::vector<param_storage> elems{resource};
        elems.push_back(add_int(resource, params, 1));
        elems.push_back(add_int(resource, params, 2));
        auto arr_fn = make_fn(resource, "array_construct", elems);
        arr_fn->set_result_type(complex_logical_type::create_list(logical_type::BIGINT));
        CHECK(gen(arr_fn, params, backend_type_t::PostgreSQL).error().type == core::error_code_t::unimplemented_yet);
        CHECK(gen(arr_fn, params, backend_type_t::ClickHouse).value() == "SELECT [1, 2] FROM `db`.`t`;");
    }
}

TEST_CASE("query gen: aggregate FILTER") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    auto* resource = &arena;
    sql_gen::generation_options_t opts;
    opts.validated = true;
    parameter_node_t params{resource};

    // name(args...) FILTER (WHERE a > 1), without an output name
    auto filtered = [&](std::string_view name, std::initializer_list<std::string_view> columns, bool distinct = false) {
        auto call = make_aggregate_expression(resource, std::string{name}, components::expressions::key_t{resource});
        for (const auto column : columns) {
            call->append_param(col_ref(resource, column));
        }
        call->set_distinct(distinct);
        auto filter = make_scalar_expression(resource, scalar_type::aggregate_filter, components::expressions::key_t{resource, "__aggfilter_0"});
        filter->append_param(expression_ptr{make_compare_expression(resource,
                                                                    compare_type::gt,
                                                                    col_ref(resource, "a"),
                                                                    add_int(resource, params, 1))});
        call->append_param(expression_ptr{filter});
        return expression_ptr{call};
    };
    auto gen = [&](const expression_ptr& expr, backend_type_t backend) {
        return sql_gen::generate_query(make_select_expr(resource, expr),
                                       &params.parameters(),
                                       backend,
                                       table_target(backend),
                                       resource,
                                       opts);
    };

    SECTION("count(*)") {
        const auto expr = filtered("count", {});
        CHECK(gen(expr, backend_type_t::PostgreSQL).value() ==
              R"(SELECT COUNT(*) FILTER (WHERE "a" > 1) FROM "schema"."t";)");
        CHECK(gen(expr, backend_type_t::MySQL).value() == "SELECT COUNT(CASE WHEN `a` > 1 THEN 1 END) FROM `db`.`t`;");
        CHECK(gen(expr, backend_type_t::ClickHouse).value() ==
              "SELECT COUNT(CASE WHEN `a` > 1 THEN 1 END) FROM `db`.`t`;");
    }
    SECTION("DISTINCT argument") {
        const auto expr = filtered("count", {"b"}, true);
        CHECK(gen(expr, backend_type_t::PostgreSQL).value() ==
              R"(SELECT COUNT(DISTINCT "b") FILTER (WHERE "a" > 1) FROM "schema"."t";)");
        CHECK(gen(expr, backend_type_t::MySQL).value() ==
              "SELECT COUNT(DISTINCT CASE WHEN `a` > 1 THEN `b` END) FROM `db`.`t`;");
    }
    SECTION("several arguments") {
        const auto expr = filtered("string_agg", {"a", "b"});
        CHECK(gen(expr, backend_type_t::PostgreSQL).value() ==
              R"(SELECT STRING_AGG("a", "b") FILTER (WHERE "a" > 1) FROM "schema"."t";)");
        CHECK(gen(expr, backend_type_t::MySQL).error().type == core::error_code_t::unimplemented_yet);
    }
}

TEST_CASE("query gen: DECIMAL product") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    auto* resource = &arena;
    sql_gen::generation_options_t opts;
    opts.validated = true;
    parameter_node_t params{resource};

    // CAST(a AS DECIMAL(width, scale)) squared, typed as the engine types it
    auto generates = [&](std::uint8_t width, std::uint8_t scale, backend_type_t backend) {
        const auto operand = complex_logical_type::create_decimal(resource, width, scale).value();
        const auto product =
            complex_logical_type::create_decimal(resource,
                                                 static_cast<std::uint8_t>(std::min(38, 2 * width)),
                                                 static_cast<std::uint8_t>(2 * scale))
                .value();
        sql_gen::column_map_t columns;
        columns["a"] = {"a", operand};
        auto target = table_target(backend);
        target.columns = &columns;
        auto expr = make_scalar_expression(resource, scalar_type::multiply, components::expressions::key_t{resource, "p"});
        expr->append_param(col_ref(resource, "a"));
        expr->append_param(col_ref(resource, "a"));
        expr->set_result_type(product);
        auto sql = sql_gen::generate_query(make_select_expr(resource, expression_ptr{expr}),
                                           &params.parameters(),
                                           backend,
                                           target,
                                           resource,
                                           opts);
        if (sql.has_error()) {
            CHECK(sql.error().type == core::error_code_t::unimplemented_yet);
        }
        return !sql.has_error();
    };

    for (const auto backend : {backend_type_t::MySQL, backend_type_t::PostgreSQL}) {
        CHECK(generates(10, 2, backend));
    }
    CHECK(generates(20, 16, backend_type_t::PostgreSQL));
    CHECK_FALSE(generates(20, 16, backend_type_t::MySQL)); // 32 fraction digits
    CHECK(generates(20, 4, backend_type_t::ClickHouse));   // Decimal128 holds 38
    CHECK_FALSE(generates(10, 2, backend_type_t::ClickHouse)); // Decimal64 holds 18 of 20
}

// The engine truncates a DECIMAL quotient at the operands' scale, where PostgreSQL and MySQL keep more digits.
TEST_CASE("query gen: DECIMAL quotient") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    auto* resource = &arena;
    parameter_node_t params(resource);
    sql_gen::generation_options_t opts;
    opts.validated = true;

    // `SELECT a / a` over DECIMAL(width, scale); empty: refused.
    auto quotient = [&](std::uint8_t width, std::uint8_t scale, backend_type_t backend) -> std::string {
        const auto operand = complex_logical_type::create_decimal(resource, width, scale).value();
        sql_gen::column_map_t columns;
        columns["a"] = {"a", operand};
        auto target = table_target(backend);
        target.columns = &columns;
        auto expr = make_scalar_expression(resource, scalar_type::divide, components::expressions::key_t{resource, "q"});
        expr->append_param(col_ref(resource, "a"));
        expr->append_param(col_ref(resource, "a"));
        expr->set_result_type(operand);
        auto sql = sql_gen::generate_query(make_select_expr(resource, expression_ptr{expr}),
                                           &params.parameters(),
                                           backend,
                                           target,
                                           resource,
                                           opts);
        if (sql.has_error()) {
            CHECK(sql.error().type == core::error_code_t::unimplemented_yet);
            return {};
        }
        return std::string{sql.value()};
    };
    auto writes = [&](std::uint8_t width, std::uint8_t scale, backend_type_t backend, const std::string& text) {
        const auto sql = quotient(width, scale, backend);
        INFO(sql);
        CHECK(sql.find(text) != std::string::npos);
    };

    writes(10, 2, backend_type_t::PostgreSQL, "(DIV(\"a\" * 100, \"a\") * 0.01)");
    writes(10, 0, backend_type_t::PostgreSQL, "(DIV(\"a\", \"a\"))");
    writes(10, 2, backend_type_t::MySQL, "((`a` * 100) DIV `a` * 0.01)");
    writes(10, 2, backend_type_t::ClickHouse, "(`a` / `a`)");
    CHECK(quotient(20, 2, backend_type_t::MySQL).empty());      // DIV answers a BIGINT
    CHECK(quotient(18, 2, backend_type_t::ClickHouse).empty()); // Decimal64 holds 18 of 20
}
