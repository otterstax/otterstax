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

#include <boost/mysql.hpp>

#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::backends::mysql {
    // Slices Boost.MySQL results into pages of <= DEFAULT_VECTOR_CAPACITY rows directly in target_types.
    // Falls back to backends::cast_column_fallback only for a page column without a direct fast path.
    [[nodiscard]] core::result_wrapper_t<std::vector<components::vector::data_chunk_t>>
    convert_results_to_pages(std::pmr::memory_resource* resource,
                             const components::casts::cast_registry_t& casts,
                             std::string_view statement,
                             const ::boost::mysql::results& results,
                             std::span<const components::types::complex_logical_type> target_types,
                             core::date::time_zone_t timezone,
                             bool as_answered);

    // Discovery schema derived from the same metadata table used by convert_results_to_pages.
    [[nodiscard]] core::result_wrapper_t<components::types::complex_logical_type>
    results_to_struct(std::pmr::memory_resource* resource, const ::boost::mysql::results& results);

    // Stateful row-batch converter emitting <= DEFAULT_VECTOR_CAPACITY-row pages as batches arrive.
    class mysql_stream_converter_t final {
    public:
        mysql_stream_converter_t(std::pmr::memory_resource* resource,
                                 const components::casts::cast_registry_t& casts,
                                 std::string_view statement,
                                 std::span<const components::types::complex_logical_type> target_types,
                                 core::date::time_zone_t timezone,
                                 bool as_answered);

        [[nodiscard]] core::error_t init(::boost::mysql::metadata_collection_view meta);
        // Stops immediately if on_page returns false.
        [[nodiscard]] core::error_t
        append_rows(const ::boost::mysql::rows_view& rows,
                    otterstax::function_ref_t<bool(components::vector::data_chunk_t)> on_page);
        [[nodiscard]] std::optional<components::vector::data_chunk_t> flush();

    private:
        std::pmr::memory_resource* resource_;
        const components::casts::cast_registry_t& casts_;
        std::string statement_;
        std::span<const components::types::complex_logical_type> target_types_;
        core::date::time_zone_t timezone_;
        bool as_answered_;
        std::vector<::boost::mysql::metadata> meta_;
        std::pmr::vector<components::types::complex_logical_type> source_types_;
        std::pmr::vector<components::types::complex_logical_type> page_types_;
        std::optional<components::vector::data_chunk_t> current_page_;
        std::size_t current_rows_{0};
    };
} // namespace otterstax::backends::mysql
