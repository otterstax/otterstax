// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "sql_function_generator.hpp"

#include "session_clock.hpp"

#include <components/compute/function.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/vector/operations/apply_quantified.hpp>
#include <components/vector/vector.hpp>

#include <algorithm>
#include <array>
#include <limits>
#include <span>

using namespace components::types;
using namespace components::logical_plan;
using namespace components::expressions;
using namespace sql_gen::detail;

namespace {
    struct function_spelling_t {
        std::string_view engine_name;
        std::string_view mysql;
        std::string_view postgres;
        std::string_view clickhouse;
    };

    // Direct 1:1 dialect spellings; empty string refuses pushdown on that backend.
    // Functions needing rewrites or semantic guards live in dialect_specializations below.
    constexpr auto function_spellings = std::to_array<function_spelling_t>(
        {// Aggregates
         {"count", "COUNT", "COUNT", "COUNT"},
         {"sum", "SUM", "SUM", "SUM"},
         {"min", "MIN", "MIN", "MIN"},
         {"max", "MAX", "MAX", "MAX"},
         {"avg", "AVG", "AVG", "AVG"},
         {"bool_and", "", "BOOL_AND", ""},
         {"bool_or", "", "BOOL_OR", ""},
         {"every", "", "EVERY", ""},
         {"bit_and", "", "BIT_AND", ""},
         {"bit_or", "", "BIT_OR", ""},
         {"bit_xor", "", "BIT_XOR", ""},
         {"string_agg", "", "STRING_AGG", ""},
         {"array_agg", "", "ARRAY_AGG", ""},
         {"var_pop", "VAR_POP", "VAR_POP", ""},
         {"var_samp", "VAR_SAMP", "VAR_SAMP", ""},
         // MySQL VARIANCE/STDDEV are population variants, whereas otterbrix matches PostgreSQL (sample).
         {"variance", "VAR_SAMP", "VARIANCE", ""},
         {"stddev_pop", "STDDEV_POP", "STDDEV_POP", ""},
         {"stddev_samp", "STDDEV_SAMP", "STDDEV_SAMP", ""},
         {"stddev", "STDDEV_SAMP", "STDDEV", ""},
         {"covar_pop", "", "COVAR_POP", ""},
         {"covar_samp", "", "COVAR_SAMP", ""},
         {"corr", "", "CORR", ""},
         {"regr_count", "", "REGR_COUNT", ""},
         {"regr_avgx", "", "REGR_AVGX", ""},
         {"regr_avgy", "", "REGR_AVGY", ""},
         {"regr_sxx", "", "REGR_SXX", ""},
         {"regr_syy", "", "REGR_SYY", ""},
         {"regr_sxy", "", "REGR_SXY", ""},
         {"regr_slope", "", "REGR_SLOPE", ""},
         {"regr_intercept", "", "REGR_INTERCEPT", ""},
         {"regr_r2", "", "REGR_R2", ""},
         // Scalar expressions
         {"coalesce", "COALESCE", "COALESCE", "coalesce"},
         {"greatest", "GREATEST", "GREATEST", "greatest"},
         {"least", "LEAST", "LEAST", "least"},
         // String functions
         {"lower", "LOWER", "LOWER", "lower"},
         {"upper", "UPPER", "UPPER", "upper"},
         {"octet_length", "OCTET_LENGTH", "OCTET_LENGTH", "length"},
         {"replace", "REPLACE", "REPLACE", "replaceAll"},
         {"reverse", "REVERSE", "REVERSE", "reverseUTF8"},
         {"translate", "", "TRANSLATE", ""},
         {"position", "", "STRPOS", "positionUTF8"},
         {"strpos", "", "STRPOS", "positionUTF8"},
         {"starts_with", "", "STARTS_WITH", "startsWith"},
         {"ascii", "", "ASCII", ""},
         {"to_hex", "", "TO_HEX", ""},
         {"quote_literal", "", "QUOTE_LITERAL", ""},
         {"quote_nullable", "", "QUOTE_NULLABLE", ""},
         {"quote_ident", "", "QUOTE_IDENT", ""},
         {"regexp_replace", "", "REGEXP_REPLACE", ""},
         {"regexp_like", "", "REGEXP_LIKE", ""},
         {"regexp_count", "", "REGEXP_COUNT", ""},
         {"regexp_instr", "", "REGEXP_INSTR", ""},
         {"regexp_substr", "", "REGEXP_SUBSTR", ""},
         {"regexp_match", "", "REGEXP_MATCH", ""},
         {"regexp_split_to_array", "", "REGEXP_SPLIT_TO_ARRAY", ""},
         {"string_to_array", "", "STRING_TO_ARRAY", ""},
         {"concat_ws", "CONCAT_WS", "CONCAT_WS", ""},
         {"format", "", "FORMAT", ""},
         // textcat (`||`) propagates NULL, matching MySQL CONCAT and ClickHouse concat.
         {"textcat", "CONCAT", "TEXTCAT", "concat"},
         {"parse_ident", "", "PARSE_IDENT", ""},
         // Math functions
         {"abs", "ABS", "ABS", "abs"},
         {"sqrt", "SQRT", "SQRT", "sqrt"},
         {"power", "POWER", "POWER", "pow"},
         {"ceil", "CEIL", "CEIL", "ceil"},
         {"ceiling", "CEILING", "CEILING", "ceil"},
         {"floor", "FLOOR", "FLOOR", "floor"},
         {"sign", "SIGN", "SIGN", ""},
         {"exp", "EXP", "EXP", "exp"},
         {"ln", "LN", "LN", "ln"},
         {"log10", "LOG10", "LOG10", "log10"},
         {"pi", "PI", "PI", "pi"},
         {"degrees", "DEGREES", "DEGREES", "degrees"},
         {"radians", "RADIANS", "RADIANS", "radians"},
         // ClickHouse gcd/lcm throw Division by zero on 0 (otterbrix/PG return |other|/0).
         {"gcd", "", "GCD", ""},
         {"lcm", "", "LCM", ""},
         {"scale", "", "SCALE", ""},
         {"min_scale", "", "MIN_SCALE", ""},
         {"width_bucket", "", "WIDTH_BUCKET", ""},
         {"erf", "", "", "erf"},
         {"erfc", "", "", "erfc"},
         {"gamma", "", "", "tgamma"},
         {"lgamma", "", "", "lgamma"},
         {"sin", "SIN", "SIN", "sin"},
         {"cos", "COS", "COS", "cos"},
         {"tan", "TAN", "TAN", "tan"},
         {"cot", "COT", "COT", ""},
         {"asin", "ASIN", "ASIN", "asin"},
         {"acos", "ACOS", "ACOS", "acos"},
         {"atan", "ATAN", "ATAN", "atan"},
         {"atan2", "ATAN2", "ATAN2", "atan2"},
         {"sind", "", "SIND", ""},
         {"cosd", "", "COSD", ""},
         {"tand", "", "TAND", ""},
         {"cotd", "", "COTD", ""},
         {"asind", "", "ASIND", ""},
         {"acosd", "", "ACOSD", ""},
         {"atand", "", "ATAND", ""},
         {"atan2d", "", "ATAN2D", ""},
         // PostgreSQL 15 has no hyperbolic functions; ClickHouse provides all six.
         {"sinh", "", "", "sinh"},
         {"cosh", "", "", "cosh"},
         {"tanh", "", "", "tanh"},
         {"asinh", "", "", "asinh"},
         {"acosh", "", "", "acosh"},
         {"atanh", "", "", "atanh"},
         // Datetime & formatting (timezone-independent)
         {"make_interval", "", "MAKE_INTERVAL", ""},
         {"justify_days", "", "JUSTIFY_DAYS", ""},
         {"justify_hours", "", "JUSTIFY_HOURS", ""},
         {"justify_interval", "", "JUSTIFY_INTERVAL", ""},
         {"isfinite", "", "ISFINITE", ""},
         {"to_date", "", "TO_DATE", ""},
         // Array functions
         {"array_append", "", "ARRAY_APPEND", "arrayPushBack"},
         {"array_cat", "", "ARRAY_CAT", "arrayConcat"},
         {"array_dims", "", "ARRAY_DIMS", ""},
         {"array_fill", "", "ARRAY_FILL", ""},
         {"array_ndims", "", "ARRAY_NDIMS", ""},
         {"array_position", "", "ARRAY_POSITION", ""},
         {"array_positions", "", "ARRAY_POSITIONS", ""},
         {"array_remove", "", "ARRAY_REMOVE", ""},
         {"array_replace", "", "ARRAY_REPLACE", ""},
         {"array_reverse", "", "", "arrayReverse"},
         {"array_to_string", "", "ARRAY_TO_STRING", ""},
         {"cardinality", "", "CARDINALITY", "length"},
         // Comparison & enum functions
         {"num_nonnulls", "", "NUM_NONNULLS", ""},
         {"num_nulls", "", "NUM_NULLS", ""},
         {"enum_first", "", "ENUM_FIRST", ""},
         {"enum_last", "", "ENUM_LAST", ""},
         {"enum_range", "", "ENUM_RANGE", ""}});

    std::string_view dialect_spelling(const function_spelling_t& entry, backend_type_t backend) {
        switch (backend) {
            case backend_type_t::PostgreSQL:
                return entry.postgres;
            case backend_type_t::ClickHouse:
                return entry.clickhouse;
            default:
                return entry.mysql;
        }
    }

    bool is_integral_type(logical_type type) noexcept {
        switch (type) {
            case logical_type::TINYINT:
            case logical_type::SMALLINT:
            case logical_type::INTEGER:
            case logical_type::BIGINT:
            case logical_type::HUGEINT:
            case logical_type::UTINYINT:
            case logical_type::USMALLINT:
            case logical_type::UINTEGER:
            case logical_type::UBIGINT:
            case logical_type::UHUGEINT:
                return true;
            default:
                return false;
        }
    }

    bool is_floating_type(logical_type type) noexcept {
        return type == logical_type::FLOAT || type == logical_type::DOUBLE;
    }

    bool check_pg_int4_operand(const param_storage& operand, std::string_view function, gen_ctx_t& ctx) {
        if (!ctx.options.validated) {
            return true;
        }
        const auto type = operand_type(operand, ctx);
        const auto logical = type ? type->type() : logical_type::NA;
        const bool fits_int4 =
            logical == logical_type::TINYINT || logical == logical_type::SMALLINT || logical == logical_type::INTEGER;
        if (!fits_int4 && !substring_bound(operand, std::numeric_limits<int32_t>::min(), ctx)) {
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "PostgreSQL " + std::string{function} + " requires integer arguments that fit int4");
            return false;
        }
        return true;
    }

    // ── dialect function specializations ─────────────────────────────────────

    void write_like(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        static constexpr std::string_view no_regex = "a regular-expression match is not generated for this backend";
        const auto& args = call.args();
        if (args.size() != 3 || !is_parameter(args[2])) {
            ctx.fail(core::error_code_t::unimplemented_yet, no_regex);
            return;
        }
        if (ctx.parameters == nullptr || !ctx.parameters->is_valid(as_parameter(args[2]))) {
            if (ctx.options.placeholders) {
                write_operand(stream, args[0], ctx);
                stream << " LIKE ";
                write_operand(stream, args[1], ctx);
                return;
            }
            ctx.fail(core::error_code_t::invalid_parameter, "plan references a parameter but no parameters were bound");
            return;
        }
        const auto& mode_value = ctx.parameters->at(as_parameter(args[2]));
        if (mode_value.is_null(0) || mode_value.type().type() != logical_type::UTINYINT) {
            ctx.fail(core::error_code_t::unimplemented_yet, no_regex);
            return;
        }
        const auto flags = components::vector::operations::match_flags_of(mode_value.get_value<uint8_t>(0));
        if (!flags.glob) {
            ctx.fail(core::error_code_t::unimplemented_yet, no_regex);
            return;
        }
        // MySQL has no ILIKE; LOWER() on both sides keeps case-insensitive semantics regardless of collation.
        const bool lower_both = flags.case_insensitive && ctx.backend == backend_type_t::MySQL;
        auto write_side = [&stream, &ctx, lower_both](const param_storage& operand) {
            if (lower_both) {
                stream << "LOWER(";
                write_operand(stream, operand, ctx);
                stream << ")";
                return;
            }
            write_operand(stream, operand, ctx);
        };
        write_side(args[0]);
        stream << (flags.negate ? " NOT " : " ") << ((flags.case_insensitive && !lower_both) ? "ILIKE " : "LIKE ");
        write_side(args[1]);
    }

    void write_boolean_test(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        static constexpr std::string_view bad_test = "boolean_test requires a constant test mode";
        if (args.size() != 2 || !is_parameter(args[1])) {
            ctx.fail(core::error_code_t::unimplemented_yet, bad_test);
            return;
        }
        if (ctx.parameters == nullptr || !ctx.parameters->is_valid(as_parameter(args[1]))) {
            ctx.fail(core::error_code_t::unimplemented_yet, bad_test);
            return;
        }
        const auto& mode_value = ctx.parameters->at(as_parameter(args[1]));
        if (mode_value.is_null(0) || mode_value.type().type() != logical_type::UTINYINT) {
            ctx.fail(core::error_code_t::unimplemented_yet, bad_test);
            return;
        }
        const auto mode = static_cast<components::compute::boolean_test_t>(mode_value.get_value<uint8_t>(0));
        if (ctx.backend == backend_type_t::ClickHouse) {
            using bt = components::compute::boolean_test_t;
            switch (mode) {
                case bt::is_true:
                    stream << "((";
                    write_operand(stream, args[0], ctx);
                    stream << ") IS NOT NULL AND (";
                    write_operand(stream, args[0], ctx);
                    stream << ") != 0)";
                    return;
                case bt::is_not_true:
                    stream << "((";
                    write_operand(stream, args[0], ctx);
                    stream << ") IS NULL OR (";
                    write_operand(stream, args[0], ctx);
                    stream << ") = 0)";
                    return;
                case bt::is_false:
                    stream << "((";
                    write_operand(stream, args[0], ctx);
                    stream << ") IS NOT NULL AND (";
                    write_operand(stream, args[0], ctx);
                    stream << ") = 0)";
                    return;
                case bt::is_not_false:
                    stream << "((";
                    write_operand(stream, args[0], ctx);
                    stream << ") IS NULL OR (";
                    write_operand(stream, args[0], ctx);
                    stream << ") != 0)";
                    return;
                case bt::is_unknown:
                    stream << "((";
                    write_operand(stream, args[0], ctx);
                    stream << ") IS NULL)";
                    return;
                case bt::is_not_unknown:
                    stream << "((";
                    write_operand(stream, args[0], ctx);
                    stream << ") IS NOT NULL)";
                    return;
            }
            ctx.fail(core::error_code_t::unimplemented_yet, bad_test);
            return;
        }
        std::string_view suffix;
        switch (mode) {
            case components::compute::boolean_test_t::is_true:
                suffix = " IS TRUE)";
                break;
            case components::compute::boolean_test_t::is_not_true:
                suffix = " IS NOT TRUE)";
                break;
            case components::compute::boolean_test_t::is_false:
                suffix = " IS FALSE)";
                break;
            case components::compute::boolean_test_t::is_not_false:
                suffix = " IS NOT FALSE)";
                break;
            case components::compute::boolean_test_t::is_unknown:
                suffix = " IS UNKNOWN)";
                break;
            case components::compute::boolean_test_t::is_not_unknown:
                suffix = " IS NOT UNKNOWN)";
                break;
            default:
                ctx.fail(core::error_code_t::unimplemented_yet, bad_test);
                return;
        }
        stream << "(";
        write_operand(stream, args[0], ctx);
        stream << suffix;
    }

    void write_is_distinct_from(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 2, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            write_infix(stream, args, " IS DISTINCT FROM ", ctx);
        } else if (ctx.backend == backend_type_t::MySQL) {
            stream << "(NOT (";
            write_operand(stream, args[0], ctx);
            stream << " <=> ";
            write_operand(stream, args[1], ctx);
            stream << "))";
        } else {
            ctx.fail(core::error_code_t::unimplemented_yet, "is_distinct_from is not supported by this backend");
        }
    }

    void write_array_construct(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (args.empty() || ctx.backend == backend_type_t::MySQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, "array_construct is not supported by this backend");
            return;
        }
        stream << (ctx.backend == backend_type_t::PostgreSQL ? "ARRAY[" : "[");
        for (size_t i = 0; i < args.size(); ++i) {
            if (i > 0) {
                stream << ", ";
            }
            write_operand(stream, args[i], ctx);
        }
        stream << "]";
    }

    void write_substring(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (args.size() != 2 && args.size() != 3) {
            ctx.fail(core::error_code_t::invalid_parameter, "substring expects two or three arguments");
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            if (ctx.options.validated) {
                for (const auto& bound : std::span{args}.subspan(1)) {
                    const auto type = operand_type(bound, ctx);
                    const auto logical = type ? type->type() : logical_type::NA;
                    const bool fits_int4 = logical == logical_type::TINYINT || logical == logical_type::SMALLINT ||
                                           logical == logical_type::INTEGER;
                    if (!fits_int4 && !substring_bound(bound, std::numeric_limits<int32_t>::min(), ctx)) {
                        ctx.fail(core::error_code_t::unimplemented_yet,
                                 "PostgreSQL substring requires bounds that fit int4");
                        return;
                    }
                }
            }
            if (!check_pg_text_operand(args[0], "substring", ctx)) {
                return;
            }
        } else if (!substring_bound(args[1], 1, ctx) || (args.size() == 3 && !substring_bound(args[2], 0, ctx))) {
            // MySQL and ClickHouse count negative starts from the end.
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "substring bounds require a positive start and a nonnegative length known at generation");
            return;
        }
        write_call(stream,
                   ctx.backend == backend_type_t::ClickHouse ? "substringUTF8" : "SUBSTRING",
                   args,
                   false,
                   false,
                   ctx);
    }

    void write_length(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (ctx.backend == backend_type_t::PostgreSQL) {
            if (check_arity(args.size(), 1, ctx) && check_pg_text_operand(args[0], call.name(), ctx)) {
                write_call(stream, "CHAR_LENGTH", args, false, false, ctx);
            }
            return;
        }
        write_call(stream,
                   ctx.backend == backend_type_t::ClickHouse ? "lengthUTF8" : "CHAR_LENGTH",
                   args,
                   call.is_distinct(),
                   call.has_star_argument(),
                   ctx);
    }

    void write_bit_length(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 1, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::ClickHouse) {
            stream << "(length(";
            write_operand(stream, args[0], ctx);
            stream << ") * 8)";
        } else {
            write_call(stream, "BIT_LENGTH", args, false, false, ctx);
        }
    }

    void write_trim(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string_view name = call.name();
        const auto& args = call.args();
        if (args.size() != 1 && args.size() != 2) {
            ctx.fail(core::error_code_t::invalid_parameter, std::string{name} + " expects one or two arguments");
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            const std::string_view pg_name = name == "btrim" ? "BTRIM" : (name == "ltrim" ? "LTRIM" : "RTRIM");
            write_call(stream, pg_name, args, false, false, ctx);
            return;
        }
        if (ctx.backend == backend_type_t::ClickHouse) {
            // ClickHouse 23.8 trimBoth/Left/Right strip all ASCII whitespace (<= 0x20), not only ' '.
            ctx.fail(core::error_code_t::unimplemented_yet, std::string{name} + " is not supported on ClickHouse");
            return;
        }
        if (args.size() == 2) {
            // MySQL TRIM(BOTH s FROM x) matches a literal substring, not a character set.
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "two-argument " + std::string{name} + " is not supported by this backend");
            return;
        }
        const std::string_view mysql_name = name == "btrim" ? "TRIM" : (name == "ltrim" ? "LTRIM" : "RTRIM");
        write_call(stream, mysql_name, args, false, false, ctx);
    }

    void write_pad(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string& name = call.name();
        const auto& args = call.args();
        if (args.size() != 2 && args.size() != 3) {
            ctx.fail(core::error_code_t::invalid_parameter, name + " expects two or three arguments");
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, name + " is not supported by this backend");
            return;
        }
        if (check_pg_int4_operand(args[1], name, ctx)) {
            write_call(stream, name == "lpad" ? "LPAD" : "RPAD", args, false, false, ctx);
        }
    }

    void write_repeat(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 2, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::ClickHouse) {
            ctx.fail(core::error_code_t::unimplemented_yet, "repeat is not supported by this backend");
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL && !check_pg_int4_operand(args[1], call.name(), ctx)) {
            return;
        }
        write_call(stream, "REPEAT", args, false, false, ctx);
    }

    void write_overlay(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (args.size() != 3 && args.size() != 4) {
            ctx.fail(core::error_code_t::invalid_parameter, "overlay expects three or four arguments");
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, "overlay is not supported by this backend");
            return;
        }
        if (!check_pg_int4_operand(args[2], "overlay", ctx) ||
            (args.size() == 4 && !check_pg_int4_operand(args[3], "overlay", ctx))) {
            return;
        }
        stream << "OVERLAY(";
        write_operand(stream, args[0], ctx);
        stream << " PLACING ";
        write_operand(stream, args[1], ctx);
        stream << " FROM ";
        write_operand(stream, args[2], ctx);
        if (args.size() == 4) {
            stream << " FOR ";
            write_operand(stream, args[3], ctx);
        }
        stream << ")";
    }

    void write_left_right(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string& name = call.name();
        const auto& args = call.args();
        if (!check_arity(args.size(), 2, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            if (check_pg_int4_operand(args[1], name, ctx)) {
                write_call(stream, name == "left" ? "LEFT" : "RIGHT", args, false, false, ctx);
            }
            return;
        }
        if (ctx.backend == backend_type_t::MySQL) {
            // MySQL returns "" on negative counts, whereas otterbrix drops |n| from the opposite end.
            if (!substring_bound(args[1], 0, ctx)) {
                ctx.fail(core::error_code_t::unimplemented_yet,
                         name + " on MySQL requires a nonnegative count known at generation");
                return;
            }
            write_call(stream, name == "left" ? "LEFT" : "RIGHT", args, false, false, ctx);
            return;
        }
        if (name == "right" && !substring_bound(args[1], 0, ctx)) {
            // ClickHouse 23.8 rightUTF8(s, -k) returns s unchanged instead of dropping the first k code points.
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "right on ClickHouse requires a nonnegative count known at generation");
            return;
        }
        write_call(stream, name == "left" ? "leftUTF8" : "rightUTF8", args, false, false, ctx);
    }

    void write_split_part(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 3, ctx)) {
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, "split_part is not supported by this backend");
            return;
        }
        if (check_pg_int4_operand(args[2], call.name(), ctx)) {
            write_call(stream, "SPLIT_PART", args, false, false, ctx);
        }
    }

    void write_chr(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 1, ctx)) {
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, "chr is not supported by this backend");
            return;
        }
        if (check_pg_int4_operand(args[0], call.name(), ctx)) {
            write_call(stream, "CHR", args, false, false, ctx);
        }
    }

    void write_md5(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 1, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::ClickHouse) {
            stream << "lower(hex(MD5(";
            write_operand(stream, args[0], ctx);
            stream << ")))";
        } else {
            write_call(stream, "MD5", args, false, false, ctx);
        }
    }

    void write_concat(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (args.empty()) {
            ctx.fail(core::error_code_t::invalid_parameter, "concat expects at least one argument");
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            write_call(stream, "CONCAT", args, false, false, ctx);
        } else if (ctx.backend == backend_type_t::MySQL) {
            // MySQL CONCAT propagates NULL, whereas CONCAT_WS('', ...) skips NULLs like otterbrix.
            stream << "CONCAT_WS(''";
            for (const auto& arg : args) {
                stream << ", ";
                write_operand(stream, arg, ctx);
            }
            stream << ")";
        } else {
            ctx.fail(core::error_code_t::unimplemented_yet, "concat is not supported by this backend");
        }
    }

    void write_pow(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (ctx.backend == backend_type_t::PostgreSQL) {
            write_infix(stream, args, " ^ ", ctx);
        } else {
            write_named_call(stream, ctx.backend == backend_type_t::ClickHouse ? "pow" : "POWER", args, 2, ctx);
        }
    }

    void write_cbrt(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        if (ctx.backend == backend_type_t::PostgreSQL || ctx.backend == backend_type_t::ClickHouse) {
            write_named_call(stream, "cbrt", call.args(), 1, ctx);
        } else {
            ctx.fail(core::error_code_t::unimplemented_yet, "cube root is not supported by this backend");
        }
    }

    void write_factorial(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        if (ctx.backend == backend_type_t::PostgreSQL) {
            write_named_call(stream, "factorial", call.args(), 1, ctx);
        } else {
            ctx.fail(core::error_code_t::unimplemented_yet, "factorial is not supported by this backend");
        }
    }

    void write_round(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (args.size() != 1 && args.size() != 2) {
            ctx.fail(core::error_code_t::invalid_parameter, "round expects one or two arguments");
            return;
        }
        if (ctx.backend == backend_type_t::ClickHouse) {
            // ClickHouse round() uses ties-to-even, whereas otterbrix rounds half away from zero.
            ctx.fail(core::error_code_t::unimplemented_yet, "round is not supported by this backend");
            return;
        }
        const auto arg_type = operand_type(args[0], ctx);
        const auto logical = arg_type ? arg_type->type() : logical_type::NA;
        const bool exact = logical == logical_type::DECIMAL || is_integral_type(logical);
        if (!exact) {
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "round on floating-point or untyped operands is not pushed down (ties-away-from-zero)");
            return;
        }
        if (args.size() == 2 && ctx.backend == backend_type_t::PostgreSQL) {
            if (logical != logical_type::DECIMAL || !check_pg_int4_operand(args[1], call.name(), ctx)) {
                ctx.fail(core::error_code_t::unimplemented_yet,
                         "PostgreSQL two-argument round requires a DECIMAL operand and int4 digits");
                return;
            }
        }
        write_call(stream, "ROUND", args, false, false, ctx);
    }

    void write_trunc(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (args.size() != 1 && args.size() != 2) {
            ctx.fail(core::error_code_t::invalid_parameter, "trunc expects one or two arguments");
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            if (args.size() == 2) {
                const auto arg_type = operand_type(args[0], ctx);
                if (!arg_type || arg_type->type() != logical_type::DECIMAL ||
                    !check_pg_int4_operand(args[1], call.name(), ctx)) {
                    ctx.fail(core::error_code_t::unimplemented_yet,
                             "PostgreSQL two-argument trunc requires a DECIMAL operand and int4 digits");
                    return;
                }
            }
            write_call(stream, "TRUNC", args, false, false, ctx);
            return;
        }
        if (ctx.backend == backend_type_t::MySQL) {
            stream << "TRUNCATE(";
            write_operand(stream, args[0], ctx);
            stream << ", ";
            if (args.size() == 2) {
                write_operand(stream, args[1], ctx);
            } else {
                stream << "0";
            }
            stream << ")";
            return;
        }
        write_call(stream, "trunc", args, false, false, ctx);
    }

    void write_mod(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 2, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            const auto lhs = operand_type(args[0], ctx);
            const auto rhs = operand_type(args[1], ctx);
            if (ctx.options.validated &&
                ((lhs && is_floating_type(lhs->type())) || (rhs && is_floating_type(rhs->type())))) {
                ctx.fail(core::error_code_t::unimplemented_yet,
                         "PostgreSQL mod does not support floating-point operands");
                return;
            }
            write_call(stream, "MOD", args, false, false, ctx);
        } else if (ctx.backend == backend_type_t::MySQL) {
            write_call(stream, "MOD", args, false, false, ctx);
        } else {
            write_call(stream, "modulo", args, false, false, ctx);
        }
    }

    void write_div(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 2, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, "div is not supported by this backend");
            return;
        }
        const auto lhs = operand_type(args[0], ctx);
        const auto rhs = operand_type(args[1], ctx);
        const bool ints = lhs && rhs && is_integral_type(lhs->type()) && is_integral_type(rhs->type());
        if (!ints) {
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "div is pushed down only for integer operands on this backend");
            return;
        }
        if (ctx.backend == backend_type_t::MySQL) {
            write_infix(stream, args, " DIV ", ctx);
        } else {
            write_call(stream, "intDiv", args, false, false, ctx);
        }
    }

    void write_log(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        const bool ch = ctx.backend == backend_type_t::ClickHouse;
        if (args.size() == 1) {
            write_call(stream, ch ? "log10" : "LOG10", args, false, false, ctx);
            return;
        }
        if (args.size() == 2) {
            if (ctx.backend == backend_type_t::MySQL) {
                write_call(stream, "LOG", args, false, false, ctx);
            } else {
                stream << "(" << (ch ? "ln(" : "LN(");
                write_operand(stream, args[1], ctx);
                stream << ") / " << (ch ? "ln(" : "LN(");
                write_operand(stream, args[0], ctx);
                stream << "))";
            }
            return;
        }
        ctx.fail(core::error_code_t::invalid_parameter, "log expects one or two arguments");
    }

    void write_make_temporal(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string& name = call.name();
        const auto& args = call.args();
        const size_t expected = name == "make_timestamp" ? 6 : 3;
        if (!check_arity(args.size(), expected, ctx)) {
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, name + " is not supported by this backend");
            return;
        }
        const size_t int_args = name == "make_date" ? 3 : (name == "make_time" ? 2 : 5);
        for (size_t i = 0; i < int_args; ++i) {
            if (!check_pg_int4_operand(args[i], name, ctx)) {
                return;
            }
        }
        const std::string_view pg_name =
            name == "make_date" ? "MAKE_DATE" : (name == "make_time" ? "MAKE_TIME" : "MAKE_TIMESTAMP");
        write_call(stream, pg_name, args, false, false, ctx);
    }

    void write_pg_non_tz_temporal(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string& name = call.name();
        const auto& args = call.args();
        const size_t expected = name == "date_bin" ? 3 : 2;
        if (!check_arity(args.size(), expected, ctx)) {
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, name + " is not supported by this backend");
            return;
        }
        const size_t value_index = name == "to_char" ? 0 : 1;
        const auto reads_client_zone = [&ctx](const auto& type) {
            return !type || (type->type() == logical_type::TIMESTAMP_TZ && !backend_has_client_zone(ctx));
        };
        if (reads_client_zone(operand_type(args[value_index], ctx))) {
            ctx.fail(core::error_code_t::unimplemented_yet,
                     name + " on PostgreSQL requires a known operand that does not read the client's time zone");
            return;
        }
        if (name == "date_bin") {
            if (reads_client_zone(operand_type(args[2], ctx))) {
                ctx.fail(core::error_code_t::unimplemented_yet,
                         "date_bin on PostgreSQL requires a known origin that does not read the client's time zone");
                return;
            }
        }
        const std::string_view pg_name =
            name == "date_part" ? "DATE_PART" : (name == "to_char" ? "TO_CHAR" : "DATE_BIN");
        write_call(stream, pg_name, args, false, false, ctx);
    }

    // An IANA name (Europe/Berlin, UTC) means one zone everywhere; an offset ('+03:00') or an abbreviation
    // does not: PostgreSQL reads '+03:00' west of UTC.
    bool names_iana_zone(const param_storage& operand, gen_ctx_t& ctx) {
        const param_storage* zone = &operand;
        while (is_expr(*zone) && as_expr(*zone)) {
            const auto& nested = *as_expr(*zone);
            if (nested.group() == expression_group::cast) {
                zone = &static_cast<const cast_expression_t&>(nested).child();
                continue;
            }
            if (nested.group() != expression_group::scalar) {
                return false;
            }
            const auto& scalar = static_cast<const scalar_expression_t&>(nested);
            if (scalar.type() != scalar_type::constant || scalar.params().size() != 1) {
                return false;
            }
            zone = &scalar.params().front();
        }
        if (!is_parameter(*zone) || ctx.parameters == nullptr) {
            return false;
        }
        const auto id = as_parameter(*zone);
        if (!ctx.parameters->is_valid(id) ||
            ctx.parameters->kind(id) == components::vector::parameter_kind::execution || ctx.parameters->is_null(id)) {
            return false;
        }
        const auto& value = ctx.parameters->at(id);
        if (value.type().type() != logical_type::TEXT && value.type().type() != logical_type::STRING_LITERAL) {
            return false;
        }
        const auto name = value.get_value<std::string_view>(0);
        return name == "UTC" || name.find('/') != std::string_view::npos;
    }

    // timezone(zone, value), what AT TIME ZONE is, and date_trunc(unit, value [, zone]).
    void write_pg_zoned_temporal(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string& name = call.name();
        const auto& args = call.args();
        const bool truncates = name == "date_trunc";
        const auto type = args.size() < 2 ? std::nullopt : operand_type(args[1], ctx);
        const bool timestamp = type && type->type() == logical_type::TIMESTAMP;
        const bool instant = type && type->type() == logical_type::TIMESTAMP_TZ;
        const bool pushed = ctx.backend == backend_type_t::PostgreSQL && (timestamp || instant) &&
                            (truncates && args.size() == 2
                                 ? timestamp || backend_has_client_zone(ctx)
                                 : args.size() == (truncates ? 3U : 2U) &&
                                       names_iana_zone(args[truncates ? 2 : 0], ctx));
        if (!pushed) {
            ctx.fail(core::error_code_t::unimplemented_yet, name + " of this value reads a zone the backend has not");
            return;
        }
        write_call(stream, truncates ? "DATE_TRUNC" : "TIMEZONE", args, false, false, ctx);
    }

    void write_overlaps(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 4, ctx)) {
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, "overlaps is not supported by this backend");
            return;
        }
        stream << "((";
        write_operand(stream, args[0], ctx);
        stream << ", ";
        write_operand(stream, args[1], ctx);
        stream << ") OVERLAPS (";
        write_operand(stream, args[2], ctx);
        stream << ", ";
        write_operand(stream, args[3], ctx);
        stream << "))";
    }

    void write_array_prepend(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const auto& args = call.args();
        if (!check_arity(args.size(), 2, ctx)) {
            return;
        }
        if (ctx.backend == backend_type_t::PostgreSQL) {
            write_call(stream, "ARRAY_PREPEND", args, false, false, ctx);
        } else if (ctx.backend == backend_type_t::ClickHouse) {
            // ClickHouse arrayPushFront takes (array, element), opposite to PostgreSQL/otterbrix.
            stream << "arrayPushFront(";
            write_operand(stream, args[1], ctx);
            stream << ", ";
            write_operand(stream, args[0], ctx);
            stream << ")";
        } else {
            ctx.fail(core::error_code_t::unimplemented_yet, "array_prepend is not supported by this backend");
        }
    }

    void write_pg_array_int4_fn(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string& name = call.name();
        const auto& args = call.args();
        if (!check_arity(args.size(), 2, ctx)) {
            return;
        }
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, name + " is not supported by this backend");
            return;
        }
        if (!check_pg_int4_operand(args[1], name, ctx)) {
            return;
        }
        const std::string_view pg_name =
            name == "array_length"
                ? "ARRAY_LENGTH"
                : (name == "array_lower" ? "ARRAY_LOWER" : (name == "array_upper" ? "ARRAY_UPPER" : "TRIM_ARRAY"));
        write_call(stream, pg_name, args, false, false, ctx);
    }

    // Immutable, unlike the engine's other pg_* functions, which read otterbrix's own catalog and stay with it.
    // PostgreSQL has it for bigint and numeric, so an integer literal alone names neither.
    void write_size_pretty(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        if (ctx.backend != backend_type_t::PostgreSQL) {
            ctx.fail(core::error_code_t::unimplemented_yet, "pg_size_pretty is not supported by this backend");
            return;
        }
        if (!check_arity(call.args().size(), 1, ctx)) {
            return;
        }
        stream << "PG_SIZE_PRETTY(CAST(";
        write_operand(stream, call.args().front(), ctx);
        stream << " AS bigint))";
    }

    struct dialect_specialization_t {
        std::string_view engine_name;
        void (*emit)(std::stringstream&, const function_expression_t&, gen_ctx_t&);
    };

    constexpr auto dialect_specializations =
        std::to_array<dialect_specialization_t>({// Operators & predicates
                                                 {components::compute::like_match_name, &write_like},
                                                 {components::compute::boolean_test_name, &write_boolean_test},
                                                 {components::compute::is_distinct_from_name, &write_is_distinct_from},
                                                 {components::compute::array_construct_name, &write_array_construct},
                                                 // String specializations
                                                 {"substring", &write_substring},
                                                 {"substr", &write_substring},
                                                 {"length", &write_length},
                                                 {"char_length", &write_length},
                                                 {"character_length", &write_length},
                                                 {"bit_length", &write_bit_length},
                                                 {"btrim", &write_trim},
                                                 {"ltrim", &write_trim},
                                                 {"rtrim", &write_trim},
                                                 {"lpad", &write_pad},
                                                 {"rpad", &write_pad},
                                                 {"repeat", &write_repeat},
                                                 {"overlay", &write_overlay},
                                                 {"left", &write_left_right},
                                                 {"right", &write_left_right},
                                                 {"split_part", &write_split_part},
                                                 {"chr", &write_chr},
                                                 {"md5", &write_md5},
                                                 {"concat", &write_concat},
                                                 // Math specializations
                                                 {"pow", &write_pow},
                                                 {"cbrt", &write_cbrt},
                                                 {"factorial", &write_factorial},
                                                 {"round", &write_round},
                                                 {"trunc", &write_trunc},
                                                 {"mod", &write_mod},
                                                 {"div", &write_div},
                                                 {"log", &write_log},
                                                 // Datetime specializations
                                                 {"make_date", &write_make_temporal},
                                                 {"make_time", &write_make_temporal},
                                                 {"make_timestamp", &write_make_temporal},
                                                 {"date_part", &write_pg_non_tz_temporal},
                                                 {"to_char", &write_pg_non_tz_temporal},
                                                 {"date_bin", &write_pg_non_tz_temporal},
                                                 {"date_trunc", &write_pg_zoned_temporal},
                                                 {"timezone", &write_pg_zoned_temporal},
                                                 {"overlaps", &write_overlaps},
                                                 // Formatting
                                                 {components::compute::pg_size_pretty_name, &write_size_pretty},
                                                 // Array specializations
                                                 {"array_prepend", &write_array_prepend},
                                                 {"array_length", &write_pg_array_int4_fn},
                                                 {"array_lower", &write_pg_array_int4_fn},
                                                 {"array_upper", &write_pg_array_int4_fn},
                                                 {"trim_array", &write_pg_array_int4_fn}});

    constexpr bool function_tables_are_disjoint_and_unique() noexcept {
        std::array<std::string_view, function_spellings.size() + dialect_specializations.size()> names{};
        size_t i = 0;
        for (const auto& entry : function_spellings) {
            names[i++] = entry.engine_name;
        }
        for (const auto& entry : dialect_specializations) {
            names[i++] = entry.engine_name;
        }
        std::ranges::sort(names);
        return std::ranges::adjacent_find(names) == names.end();
    }

    static_assert(function_tables_are_disjoint_and_unique(),
                  "function_spellings and dialect_specializations must be unique and disjoint");
} // namespace

namespace sql_gen::detail {
    void write_whitelisted_call(std::stringstream& stream,
                                std::string_view function,
                                const std::pmr::vector<param_storage>& args,
                                bool distinct,
                                bool star,
                                gen_ctx_t& ctx) {
        if (ctx.failed()) {
            return;
        }
        const function_spelling_t* entry = nullptr;
        for (const auto& candidate : function_spellings) {
            if (candidate.engine_name == function) {
                entry = &candidate;
                break;
            }
        }
        if (entry == nullptr) {
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "function is not pushed down to the backend: ",
                     std::string{function});
            return;
        }
        const std::string_view spelling = dialect_spelling(*entry, ctx.backend);
        if (spelling.empty()) {
            ctx.fail(core::error_code_t::unimplemented_yet,
                     "function is not supported by this backend: ",
                     std::string{function});
            return;
        }
        const bool min_max = function == "min" || function == "max";
        if (min_max || function == "greatest" || function == "least") {
            for (const auto& arg : args) {
                if (!check_ordered_operand(arg, ctx)) {
                    return;
                }
                if (const auto type = operand_type(arg, ctx); min_max && type && type->type() == logical_type::UUID) {
                    ctx.fail(core::error_code_t::unimplemented_yet,
                             "PostgreSQL 15 has no such aggregate over uuid: ",
                             std::string{function});
                    return;
                }
            }
        }
        write_call(stream, spelling, args, distinct, star, ctx);
    }

    void write_function(std::stringstream& stream, const function_expression_t& call, gen_ctx_t& ctx) {
        const std::string_view name = call.name();
        for (const auto& spec : dialect_specializations) {
            if (spec.engine_name == name) {
                spec.emit(stream, call, ctx);
                return;
            }
        }
        write_whitelisted_call(stream, name, call.args(), call.is_distinct(), call.has_star_argument(), ctx);
    }
} // namespace sql_gen::detail
