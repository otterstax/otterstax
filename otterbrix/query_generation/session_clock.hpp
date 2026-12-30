// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "sql_function_generator.hpp"

#include <components/expressions/expression.hpp>
#include <components/vector/vector.hpp>
#include <core/date/time_zone.hpp>

#include <optional>

namespace sql_gen::detail {
    // The value of an expression that reads the statement's clock or the client's time zone and nothing
    // of a row (now(), CURRENT_DATE - 7, date_trunc('day', now()), a zoned cast of a literal), computed by
    // the engine's own kernels: a backend's clock and zone are not the client's. nullopt when it is no such
    // expression, when the statement's clock is not known, when the engine refuses it and when it is NULL.
    std::optional<components::vector::vector_t> session_constant(const components::expressions::expression_i& expr,
                                                                 gen_ctx_t& ctx);

    // A cast between a type with a time zone and one without reads the session's zone.
    bool crosses_time_zone(components::types::logical_type source, components::types::logical_type target) noexcept;

    // Whether the client's zone reads every instant as UTC, the zone of every backend session. The engine
    // does not name a zone, so its offsets are sampled: a place's zone has its local mean time in 1800 and
    // its summer time in one of the months.
    bool reads_as_utc(const core::date::time_zone_t& zone);

    // Whether the backend's session reads the zone as the client's does.
    bool backend_has_client_zone(gen_ctx_t& ctx);
} // namespace sql_gen::detail
