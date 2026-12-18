// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "types/explain_text.hpp"

#include <components/vector/data_chunk.hpp>
#include <core/result_wrapper.hpp>

#include <functional>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::session {

    // The table of a connection the EXPLAIN `lines` INSERTs into, as otterbrix names it; none without one.
    std::optional<std::string> inserted_table(const std::vector<std::string>& lines);

    // The `lines` of an EXPLAIN (runtime::render_explain) with the accesses to tables completed: what the backend
    // actors told of the reads of whole tables and of an INSERT (`accesses`, in the order of the plan) at their
    // lines, a local table as OtterStax's own or, when `is_kafka_source` knows its name, as rows of Kafka. An access
    // to a backend nothing was told of is an error: what it is sent and expected to answer is never left out.
    core::result_wrapper_t<std::vector<std::string>>
    place_tables(std::pmr::memory_resource* resource,
                 std::vector<std::string> lines,
                 std::vector<otterstax::explain::scan_t> accesses,
                 const std::function<bool(std::string_view)>& is_kafka_source);

} // namespace otterstax::session
