// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "session_clock.hpp"

#include "utility/tracy_profiler.hpp"

#include <components/expressions/cast_expression.hpp>
#include <components/expressions/execution_dag_builder.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/vector/data_chunk.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <string_view>

using namespace components::expressions;
using components::types::logical_type;

namespace {
    // The engine's functions of the statement's clock and of the session's zone, none volatile.
    constexpr auto session_functions = std::to_array<std::string_view>({"now",
                                                                        "transaction_timestamp",
                                                                        "statement_timestamp",
                                                                        "current_date",
                                                                        "current_time",
                                                                        "current_timestamp",
                                                                        "localtime",
                                                                        "localtimestamp",
                                                                        "timezone",
                                                                        "convert_tz",
                                                                        "date_trunc",
                                                                        "date_part",
                                                                        "date_add",
                                                                        "date_subtract",
                                                                        "make_timestamptz",
                                                                        "to_timestamp",
                                                                        "to_char",
                                                                        "age"});

    // Every leaf is a literal, a bound value or a function of the statement; `session` is set when one of
    // the nodes reads the clock or the zone. A value of kind execution is not known at the offer, whose
    // verdict must be the run's.
    bool constant(const param_storage& operand, bool& session, sql_gen::detail::gen_ctx_t& ctx);

    bool constant(const expression_i& expr, bool& session, sql_gen::detail::gen_ctx_t& ctx) {
        const auto all = [&](const auto& operands) {
            return std::ranges::all_of(operands, [&](const auto& operand) { return constant(operand, session, ctx); });
        };
        switch (expr.group()) {
            case expression_group::function: {
                const auto& call = static_cast<const function_expression_t&>(expr);
                const bool listed = std::ranges::find(session_functions, call.name()) != session_functions.end();
                if (call.function() == nullptr || call.volatility() == components::compute::volatility_t::volatile_ ||
                    (!listed && call.volatility() != components::compute::volatility_t::immutable)) {
                    return false;
                }
                session = session || listed;
                return all(call.args());
            }
            case expression_group::cast: {
                const auto& cast = static_cast<const cast_expression_t&>(expr);
                if (!cast.cast() || !constant(cast.child(), session, ctx)) {
                    return false;
                }
                const auto source = sql_gen::detail::operand_type(cast.child(), ctx);
                session = session || (source && sql_gen::detail::crosses_time_zone(source->type(),
                                                                                  cast.result_type().type()));
                return true;
            }
            case expression_group::scalar: {
                const auto& scalar = static_cast<const scalar_expression_t&>(expr);
                switch (scalar.type()) {
                    case scalar_type::constant:
                    case scalar_type::add:
                    case scalar_type::subtract:
                    case scalar_type::multiply:
                    case scalar_type::divide:
                    case scalar_type::mod:
                    case scalar_type::unary_minus:
                        return !scalar.params().empty() && all(scalar.params());
                    default:
                        return false;
                }
            }
            default:
                return false;
        }
    }

    bool constant(const param_storage& operand, bool& session, sql_gen::detail::gen_ctx_t& ctx) {
        if (is_parameter(operand)) {
            const auto id = as_parameter(operand);
            return ctx.parameters->is_valid(id) &&
                   ctx.parameters->kind(id) != components::vector::parameter_kind::execution;
        }
        return is_expr(operand) && as_expr(operand) && constant(*as_expr(operand), session, ctx);
    }
} // namespace

namespace sql_gen::detail {
    std::optional<components::vector::vector_t> session_constant(const expression_i& expr, gen_ctx_t& ctx) {
        bool session = false;
        if (ctx.options.clock == nullptr || ctx.parameters == nullptr || !constant(expr, session, ctx) || !session) {
            return std::nullopt;
        }
        OTX_ZONE_N("sql_gen::session_constant");
        components::vector::data_chunk_t row{ctx.resource, {}, 1};
        row.set_cardinality(1);
        const std::array<const expression_i*, 1> values{&expr};
        auto graph = build_graph(ctx.resource,
                                 *ctx.parameters,
                                 core::span<const expression_i* const>{values.data(), values.size()},
                                 row.types());
        if (graph.has_error()) {
            return std::nullopt;
        }
        auto computed = run_graph(graph.value().get(), *ctx.parameters, row, *ctx.options.clock);
        if (computed.has_error() || computed.value().column_count() != 1 || computed.value().data[0].is_null(0)) {
            return std::nullopt;
        }
        return std::move(computed.value().data[0]);
    }

    bool crosses_time_zone(logical_type source, logical_type target) noexcept {
        const auto zoned = [](logical_type type) {
            return type == logical_type::TIMESTAMP_TZ || type == logical_type::TIME_TZ;
        };
        return source != target && (zoned(source) || zoned(target));
    }

    bool reads_as_utc(const core::date::time_zone_t& zone) {
        using namespace std::chrono;
        const auto is_utc_at = [&zone](sys_days day) {
            constexpr sys_days epoch{year{2000} / January / 1};
            return zone.offset_at(core::date::timestamptz_t{duration_cast<microseconds>(day - epoch)}).count() == 0;
        };
        if (!is_utc_at(year{1800} / January / 1)) {
            return false;
        }
        for (year_month month = year{1900} / January; month < year{2100} / January; month += months{1}) {
            if (!is_utc_at(month / 15)) {
                return false;
            }
        }
        return true;
    }

    bool backend_has_client_zone(gen_ctx_t& ctx) {
        if (!ctx.client_is_utc) {
            ctx.client_is_utc = ctx.options.clock != nullptr && reads_as_utc(ctx.options.clock->timezone_offset);
        }
        return *ctx.client_is_utc;
    }
} // namespace sql_gen::detail
