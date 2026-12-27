// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <components/types/types.hpp>
#include <components/vector/vector.hpp>
#include <components/vector/vector_buffer.hpp>
#include <core/result_wrapper.hpp>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

namespace otterstax::backends {
    template<typename Fn>
    concept column_type_fn_c = requires(Fn& fn, std::size_t col) {
        { fn(col) } -> std::convertible_to<components::types::complex_logical_type>;
    };

    [[nodiscard]] inline core::error_t column_count_mismatch(std::pmr::memory_resource* resource,
                                                             std::string_view dialect_name,
                                                             std::string_view statement,
                                                             std::size_t got,
                                                             std::size_t expected) {
        std::string what;
        what.reserve(dialect_name.size() + statement.size() + 128);
        what += "the ";
        what += dialect_name;
        what += " statement ";
        what += statement;
        what += " answered ";
        what += std::to_string(got);
        what += " columns where ";
        what += std::to_string(expected);
        what += " are expected: the remote table changed since it was registered";
        return core::error_t{core::error_code_t::datatype_mismatch,
                             std::pmr::string{what.data(), what.size(), resource}};
    }

    [[nodiscard]] inline core::error_t converter_value_error(std::pmr::memory_resource* resource,
                                                             std::string_view dialect_name,
                                                             std::string_view col,
                                                             std::size_t row,
                                                             std::string_view msg,
                                                             core::error_code_t code) {
        std::string what;
        what.reserve(dialect_name.size() + col.size() + msg.size() + 48);
        what += dialect_name;
        what += ": row ";
        what += std::to_string(row);
        what += " of column '";
        what += col;
        what += "': ";
        what += msg;
        return core::error_t{code, std::pmr::string{what.data(), what.size(), resource}};
    }

    [[nodiscard]] inline std::pmr::vector<components::types::complex_logical_type>
    build_page_types(std::pmr::memory_resource* resource,
                     std::span<const components::types::complex_logical_type> target_types,
                     std::span<const components::types::complex_logical_type> fallback_types,
                     bool as_answered) {
        const auto& source = as_answered ? fallback_types : target_types;
        std::pmr::vector<components::types::complex_logical_type> page_types{resource};
        page_types.reserve(source.size());
        for (const auto& type : source) {
            page_types.emplace_back(type);
        }
        return page_types;
    }

    template<column_type_fn_c FallbackFn>
    [[nodiscard]] std::pmr::vector<components::types::complex_logical_type>
    build_page_types(std::pmr::memory_resource* resource,
                     std::size_t ncols,
                     std::span<const components::types::complex_logical_type> target_types,
                     bool as_answered,
                     FallbackFn&& fallback_type) {
        std::pmr::vector<components::types::complex_logical_type> page_types{resource};
        page_types.reserve(ncols);
        for (std::size_t c = 0; c < ncols; ++c) {
            page_types.emplace_back(as_answered ? fallback_type(c) : target_types[c]);
        }
        return page_types;
    }

    [[nodiscard]] inline std::optional<components::types::complex_logical_type>
    make_decimal_type(std::pmr::memory_resource* resource,
                      long long width,
                      long long scale,
                      const std::string& alias) {
        using components::types::complex_logical_type;
        using components::types::DECIMAL_MAX_WIDTH;
        if (width < 1 || width > DECIMAL_MAX_WIDTH || scale < 0 || scale > width) {
            return std::nullopt;
        }
        auto type = complex_logical_type::create_decimal(resource,
                                                         static_cast<uint8_t>(width),
                                                         static_cast<uint8_t>(scale),
                                                         alias);
        if (type.has_error()) {
            return std::nullopt;
        }
        return std::move(type.value());
    }

    [[nodiscard]] inline components::vector::string_vector_buffer_t*
    ensure_string_buffer(components::vector::vector_t& dst) {
        if (!dst.auxiliary()) {
            dst.set_auxiliary(std::make_unique<components::vector::string_vector_buffer_t>(dst.resource()));
        }
        return static_cast<components::vector::string_vector_buffer_t*>(dst.auxiliary().get());
    }

    inline void store_string(components::vector::string_vector_buffer_t* buf,
                             std::string_view* out,
                             std::size_t row,
                             std::string_view sv) {
        auto* ptr = static_cast<char*>(buf->insert(sv));
        out[row] = std::string_view{ptr, sv.size()};
    }
} // namespace otterstax::backends
