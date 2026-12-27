// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <components/casts/cast_registry.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <components/vector/vector.hpp>
#include <core/date/time_zone.hpp>
#include <core/result_wrapper.hpp>

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <string_view>
#include <vector>

namespace otterstax::backends {
    // Fallback cast for a single page column when a dialect's chunk_converter has no direct fast path.
    [[nodiscard]] core::result_wrapper_t<components::vector::vector_t>
    cast_column_fallback(std::pmr::memory_resource* resource,
                         const components::casts::cast_registry_t& casts,
                         std::string_view statement,
                         std::size_t column_index,
                         const components::types::complex_logical_type& declared,
                         core::date::time_zone_t timezone,
                         const components::vector::vector_t& source,
                         std::uint64_t count);

    // Adapts a prebuilt chunk returned by a mock connector bypassing the driver handler into <=1024-row target pages.
    [[nodiscard]] core::result_wrapper_t<std::vector<components::vector::data_chunk_t>>
    adapt_preloaded_chunk(std::pmr::memory_resource* resource,
                          const components::casts::cast_registry_t& casts,
                          std::string_view statement,
                          std::span<const components::types::complex_logical_type> target_types,
                          core::date::time_zone_t timezone,
                          bool as_answered,
                          components::vector::data_chunk_t chunk);
} // namespace otterstax::backends
