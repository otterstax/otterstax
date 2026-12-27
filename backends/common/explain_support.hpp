// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_session.hpp"
#include "types/explain_text.hpp"

#include <components/casts/cast_registry.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/result_wrapper.hpp>

#include <cstdint>
#include <memory_resource>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::backends {
    [[nodiscard]] core::result_wrapper_t<std::vector<std::string>>
    format_explain_plan(std::pmr::memory_resource* resource,
                        const components::casts::cast_registry_t& casts,
                        std::string_view request,
                        std::vector<components::vector::data_chunk_t>& chunks);

    [[nodiscard]] core::result_wrapper_t<otterstax::explain::scan_t>
    build_explain_insert(std::pmr::memory_resource* resource,
                         const alias_t& alias,
                         std::uint64_t max_rows,
                         const registered_table_t& table,
                         std::string relation,
                         const otterstax::explain::insert_t& insert);
} // namespace otterstax::backends
