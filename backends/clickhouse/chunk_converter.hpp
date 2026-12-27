// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "utility/function_ref.hpp"

#include <components/casts/cast_registry.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/date/time_zone.hpp>
#include <core/result_wrapper.hpp>

#undef DAY
#undef SECOND

#include <clickhouse/block.h>

#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace otterstax::backends::clickhouse {
    // Slices ClickHouse blocks into pages of <= DEFAULT_VECTOR_CAPACITY rows directly in target_types.
    // Falls back to backends::cast_column_fallback only for a page column without a direct fast path.
    [[nodiscard]] core::result_wrapper_t<std::vector<components::vector::data_chunk_t>>
    convert_blocks_to_pages(std::pmr::memory_resource* resource,
                            const components::casts::cast_registry_t& casts,
                            std::string_view statement,
                            const std::vector<::clickhouse::Block>& blocks,
                            std::span<const components::types::complex_logical_type> target_types,
                            const std::vector<std::optional<std::string>>& declared_remote_types,
                            core::date::time_zone_t timezone,
                            bool as_answered);

    // Slices one ClickHouse block into <= DEFAULT_VECTOR_CAPACITY pages and passes each to emit.
    // Stops early with no_error() if is_cancelled() or emit() requests cancellation.
    [[nodiscard]] core::error_t
    convert_block_to_pages(std::pmr::memory_resource* resource,
                           const components::casts::cast_registry_t& casts,
                           std::string_view statement,
                           const ::clickhouse::Block& block,
                           std::size_t result_offset,
                           std::span<const components::types::complex_logical_type> target_types,
                           const std::vector<std::optional<std::string>>& declared_remote_types,
                           core::date::time_zone_t timezone,
                           bool as_answered,
                           otterstax::function_ref_t<bool()> is_cancelled,
                           otterstax::function_ref_t<bool(components::vector::data_chunk_t)> emit);

    // Schema of a discovery probe header block, applying system.columns type overrides by column name.
    [[nodiscard]] components::types::complex_logical_type
    block_to_struct(std::pmr::memory_resource* resource,
                    const ::clickhouse::Block& block,
                    const std::unordered_map<std::string, std::string>& named_type_overrides);
} // namespace otterstax::backends::clickhouse
