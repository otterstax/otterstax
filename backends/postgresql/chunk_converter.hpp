// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <components/casts/cast_registry.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <components/vector/vector.hpp>
#include <core/date/time_zone.hpp>
#include <core/result_wrapper.hpp>

#undef DAY
#undef SECOND

#include <libpq-fe.h>

#include <cstddef>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace otterstax::backends::postgresql {
    struct pg_enum_descriptor {
        std::string typname;
        std::vector<std::string> values;
    };
    using pg_enum_oid_map = std::unordered_map<unsigned int, pg_enum_descriptor>;

    // Slices a PGresult into pages of <= DEFAULT_VECTOR_CAPACITY rows directly in target_types.
    // Falls back to backends::cast_column_fallback only for a page column without a direct fast path.
    [[nodiscard]] core::result_wrapper_t<std::vector<components::vector::data_chunk_t>>
    convert_result_to_pages(std::pmr::memory_resource* resource,
                            const components::casts::cast_registry_t& casts,
                            std::string_view statement,
                            PGresult* result,
                            const pg_enum_oid_map& enum_oids,
                            std::span<const components::types::complex_logical_type> target_types,
                            core::date::time_zone_t timezone,
                            bool as_answered);

    // Schema of a discovery probe PGresult, decoding enum OIDs via enum_oids.
    [[nodiscard]] components::types::complex_logical_type
    result_to_struct(std::pmr::memory_resource* resource, PGresult* result, const pg_enum_oid_map& enum_oids);

    // Accumulates single-row PGresult tuples into <= DEFAULT_VECTOR_CAPACITY pages in target_types.
    class pg_stream_accumulator_t final {
    public:
        pg_stream_accumulator_t(std::pmr::memory_resource* resource,
                                const components::casts::cast_registry_t& casts,
                                std::string_view statement,
                                const pg_enum_oid_map& enum_oids,
                                std::span<const components::types::complex_logical_type> target_types,
                                core::date::time_zone_t timezone,
                                bool as_answered);

        [[nodiscard]] core::error_t init(PGresult* first_result);
        [[nodiscard]] core::error_t append_row(PGresult* row_result);
        [[nodiscard]] core::result_wrapper_t<components::vector::data_chunk_t> take_page();

        [[nodiscard]] bool initialized() const noexcept { return initialized_; }
        [[nodiscard]] bool has_rows() const noexcept { return row_count_ > 0; }
        [[nodiscard]] bool page_full() const noexcept;

    private:
        struct column_plan_t {
            Oid pg_type{0};
            int typmod{-1};
            bool use_fallback{false};
            components::types::complex_logical_type source_type{components::types::logical_type::NA};
            std::optional<components::vector::vector_t> source_buf{};
        };

        std::pmr::memory_resource* resource_;
        const components::casts::cast_registry_t* casts_;
        std::string_view statement_;
        const pg_enum_oid_map* enum_oids_;
        std::span<const components::types::complex_logical_type> target_types_;
        core::date::time_zone_t timezone_;
        bool as_answered_;
        bool initialized_{false};
        std::pmr::vector<components::types::complex_logical_type> page_types_;
        std::vector<column_plan_t> columns_;
        std::optional<components::vector::data_chunk_t> page_{};
        std::size_t row_count_{0};
        std::size_t global_row_index_{0};
    };
} // namespace otterstax::backends::postgresql
