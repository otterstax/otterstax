// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <services/collection/explain/explain_renderer.hpp>

namespace otterstax::runtime {

    // otterbrix's plan as the text of an EXPLAIN (one column "QUERY PLAN", a row per line), each
    // operation saying who computes it: the engine, or the connection it is pushed down to
    // (types/explain_text.hpp). Registered in slot explain::render_id by engine_t::open.
    components::cursor::cursor_t_ptr render_explain(std::pmr::memory_resource* resource,
                                                    const services::collection::explain_plan_node& root,
                                                    bool analyze);

} // namespace otterstax::runtime
