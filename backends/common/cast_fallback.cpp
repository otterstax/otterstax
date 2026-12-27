// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/cast_fallback.hpp"

#include "utility/tracy_profiler.hpp"

#include <components/execution_context/graph_execution_context.hpp>

#include <algorithm>
#include <string>

namespace otterstax::backends {
    core::result_wrapper_t<components::vector::vector_t>
    cast_column_fallback(std::pmr::memory_resource* resource,
                         const components::casts::cast_registry_t& casts,
                         std::string_view statement,
                         std::size_t column_index,
                         const components::types::complex_logical_type& declared,
                         core::date::time_zone_t timezone,
                         const components::vector::vector_t& source,
                         std::uint64_t count) {
        OTX_ZONE_N("backends::cast_column_fallback");
        const auto alias = declared.has_alias() ? declared.alias() : std::string{};
        auto name_of = [&] {
            return "column " + std::to_string(column_index + 1) + " (" + alias + ") of the remote statement " +
                   std::string{statement};
        };
        auto cast = casts.resolve(source.type(), declared, components::casts::cast_type::explicit_only);
        if (!cast) {
            return core::error_t(
                core::error_code_t::datatype_mismatch,
                std::pmr::string{(name_of() + ": the backend's type has no cast to the declared one").c_str(),
                                 resource});
        }
        const components::graph_execution_context context{timezone};
        components::vector::vector_t converted(resource, declared, std::max<std::uint64_t>(count, 1));
        if (auto error = (*cast)(components::casts::cast_kind::cast, source, &converted, context, count);
            error.contains_error()) {
            return core::error_t(error.type,
                                 std::pmr::string{(name_of() + ": " + std::string{error.what}).c_str(), resource});
        }
        if (!alias.empty()) {
            converted.set_type_alias(alias);
        }
        return converted;
    }

    core::result_wrapper_t<std::vector<components::vector::data_chunk_t>>
    adapt_preloaded_chunk(std::pmr::memory_resource* resource,
                          const components::casts::cast_registry_t& casts,
                          std::string_view statement,
                          std::span<const components::types::complex_logical_type> target_types,
                          core::date::time_zone_t timezone,
                          bool as_answered,
                          components::vector::data_chunk_t chunk) {
        OTX_ZONE_N("backends::adapt_preloaded_chunk");
        if (!as_answered) {
            if (chunk.column_count() != target_types.size()) {
                return core::error_t(
                    core::error_code_t::datatype_mismatch,
                    std::pmr::string{("the remote statement " + std::string{statement} + " answered " +
                                      std::to_string(chunk.column_count()) + " columns where " +
                                      std::to_string(target_types.size()) +
                                      " are expected: the remote table changed since it was registered")
                                         .c_str(),
                                     resource});
            }
            const auto count = chunk.size();
            for (std::size_t i = 0; i < target_types.size(); ++i) {
                auto& column = chunk.data[i];
                const auto& declared = target_types[i];
                if (column.type() == declared) {
                    if (declared.has_alias()) {
                        column.set_type_alias(declared.alias());
                    }
                    continue;
                }
                auto converted = cast_column_fallback(resource, casts, statement, i, declared, timezone, column, count);
                if (converted.has_error()) {
                    return converted.error();
                }
                column = std::move(converted.value());
            }
        }
        std::vector<components::vector::data_chunk_t> pages;
        const auto total = chunk.size();
        if (total == 0) {
            return pages;
        }
        if (total <= components::vector::DEFAULT_VECTOR_CAPACITY) {
            pages.push_back(std::move(chunk));
            return pages;
        }
        for (std::uint64_t offset = 0; offset < total; offset += components::vector::DEFAULT_VECTOR_CAPACITY) {
            const auto count =
                std::min<std::uint64_t>(total - offset, components::vector::DEFAULT_VECTOR_CAPACITY);
            pages.push_back(chunk.partial_copy(resource, offset, count));
        }
        return pages;
    }
} // namespace otterstax::backends
