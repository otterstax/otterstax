// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/mysql/chunk_converter.hpp"

#include "backends/common/cast_fallback.hpp"
#include "backends/common/converter_utils.hpp"
#include "utility/tracy_profiler.hpp"

#include <components/casts/kernels/string_cast.hpp>
#include <components/vector/vector.hpp>
#include <components/vector/vector_buffer.hpp>
#include <components/vector/vector_operations.hpp>
#include <core/date/date_types.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <optional>
#include <sstream>
#include <string>
#include <utility>

namespace otterstax::backends::mysql {
    namespace {
        namespace bm = ::boost::mysql;
        using components::casts::kernels::detail::parse_outcome;
        using components::types::complex_logical_type;
        using components::types::decimal_logical_type_extension;
        using components::types::int128_t;
        using components::types::logical_type;
        using components::types::physical_type;
        using components::vector::data_chunk_t;
        using components::vector::DEFAULT_VECTOR_CAPACITY;
        using components::vector::vector_t;

        enum class write_status_t : std::uint8_t
        {
            ok,
            fallback,
            malformed,
            out_of_range
        };

        struct write_result_t {
            write_status_t status{write_status_t::ok};
            std::size_t bad_row{0};
        };

        core::error_t make_error(std::pmr::memory_resource* resource,
                                 core::error_code_t code,
                                 std::string_view what) {
            return core::error_t{code, std::pmr::string{what.data(), what.size(), resource}};
        }

        core::error_t value_error(std::pmr::memory_resource* resource,
                                  std::string_view column_name,
                                  std::size_t row_index,
                                  write_status_t status) {
            const bool out_of_range = status == write_status_t::out_of_range;
            return converter_value_error(resource,
                                         "mysql",
                                         column_name,
                                         row_index,
                                         out_of_range ? "value is out of the column's range"
                                                      : "value has no reading as the column's type",
                                         out_of_range ? core::error_code_t::numeric_value_out_of_range
                                                      : core::error_code_t::invalid_text_representation);
        }

        core::result_wrapper_t<complex_logical_type> column_type_from_meta(std::pmr::memory_resource* resource,
                                                                           const bm::metadata& column) {
            const std::string name{column.column_name()};
            const bool is_signed = !column.is_unsigned();
            switch (column.type()) {
                case bm::column_type::tinyint:
                    // TINYINT(1) is MySQL's BOOLEAN spelling; other widths remain integer.
                    if (column.column_length() == 1) {
                        return complex_logical_type{logical_type::BOOLEAN, name};
                    }
                    return complex_logical_type{is_signed ? logical_type::TINYINT : logical_type::UTINYINT, name};
                case bm::column_type::year:
                case bm::column_type::smallint:
                    return complex_logical_type{is_signed ? logical_type::SMALLINT : logical_type::USMALLINT, name};
                case bm::column_type::int_:
                case bm::column_type::mediumint:
                    return complex_logical_type{is_signed ? logical_type::INTEGER : logical_type::UINTEGER, name};
                case bm::column_type::bigint:
                    return complex_logical_type{is_signed ? logical_type::BIGINT : logical_type::UBIGINT, name};
                case bm::column_type::bit:
                    return complex_logical_type{logical_type::UBIGINT, name};
                case bm::column_type::float_:
                    return complex_logical_type{logical_type::FLOAT, name};
                case bm::column_type::double_:
                    return complex_logical_type{logical_type::DOUBLE, name};
                case bm::column_type::decimal: {
                    const long long scale = column.decimals();
                    const long long precision = static_cast<long long>(column.column_length()) - (scale > 0 ? 1 : 0) -
                                                (column.is_unsigned() ? 0 : 1);
                    if (auto decimal = make_decimal_type(resource, precision, scale, name)) {
                        return std::move(*decimal);
                    }
                    return complex_logical_type{logical_type::TEXT, name};
                }
                case bm::column_type::text:
                case bm::column_type::char_:
                case bm::column_type::varchar:
                case bm::column_type::enum_:
                case bm::column_type::set:
                case bm::column_type::json:
                case bm::column_type::binary:
                case bm::column_type::varbinary:
                case bm::column_type::blob:
                case bm::column_type::geometry:
                    return complex_logical_type{logical_type::TEXT, name};
                case bm::column_type::date:
                    return complex_logical_type{logical_type::DATE, name};
                case bm::column_type::datetime:
                    return complex_logical_type{logical_type::TIMESTAMP, name};
                case bm::column_type::timestamp:
                    return complex_logical_type{logical_type::TIMESTAMP_TZ, name};
                case bm::column_type::time:
                    return complex_logical_type{logical_type::TIME, name};
                default: {
                    std::ostringstream what;
                    what << "mysql: unsupported column type " << column.type() << " for column '" << name << "'";
                    return make_error(resource, core::error_code_t::unimplemented_yet, what.str());
                }
            }
        }

        std::optional<std::chrono::sys_days> calendar_day(int year, unsigned month, unsigned day) noexcept {
            const std::chrono::year_month_day ymd{std::chrono::year{year},
                                                  std::chrono::month{month},
                                                  std::chrono::day{day}};
            if (!ymd.ok()) {
                return std::nullopt;
            }
            return std::chrono::sys_days{ymd};
        }

        std::optional<core::date::microseconds> datetime_micros(const bm::datetime& value) noexcept {
            const auto day = calendar_day(static_cast<int>(value.year()), value.month(), value.day());
            if (!day) {
                return std::nullopt;
            }
            const core::date::microseconds time_of_day{
                static_cast<int64_t>(value.hour()) * 3'600'000'000 +
                static_cast<int64_t>(value.minute()) * 60'000'000 +
                static_cast<int64_t>(value.second()) * 1'000'000 +
                static_cast<int64_t>(value.microsecond())};
            return core::date::from_sys_days_us(*day, time_of_day);
        }

        std::optional<std::string_view> format_date(const bm::date& value, char* buf, std::size_t size) {
            if (!calendar_day(static_cast<int>(value.year()), value.month(), value.day())) {
                return std::nullopt;
            }
            const int n = std::snprintf(buf,
                                        size,
                                        "%04u-%02u-%02u",
                                        static_cast<unsigned>(value.year()),
                                        static_cast<unsigned>(value.month()),
                                        static_cast<unsigned>(value.day()));
            if (n <= 0) {
                return std::nullopt;
            }
            return std::string_view{buf, static_cast<std::size_t>(n)};
        }

        std::optional<std::string_view>
        format_datetime(const bm::datetime& value, bool with_utc_suffix, char* buf, std::size_t size) {
            if (!calendar_day(static_cast<int>(value.year()), value.month(), value.day())) {
                return std::nullopt;
            }
            int n = std::snprintf(buf,
                                  size,
                                  "%04u-%02u-%02u %02u:%02u:%02u",
                                  static_cast<unsigned>(value.year()),
                                  static_cast<unsigned>(value.month()),
                                  static_cast<unsigned>(value.day()),
                                  static_cast<unsigned>(value.hour()),
                                  static_cast<unsigned>(value.minute()),
                                  static_cast<unsigned>(value.second()));
            if (n <= 0) {
                return std::nullopt;
            }
            std::size_t pos = static_cast<std::size_t>(n);
            if (value.microsecond() != 0) {
                n = std::snprintf(buf + pos, size - pos, ".%06u", static_cast<unsigned>(value.microsecond()));
                if (n <= 0) {
                    return std::nullopt;
                }
                pos += static_cast<std::size_t>(n);
            }
            if (with_utc_suffix && pos + 3 < size) {
                buf[pos++] = '+';
                buf[pos++] = '0';
                buf[pos++] = '0';
            }
            return std::string_view{buf, pos};
        }

        std::optional<std::string_view> format_time(int64_t micros, char* buf, std::size_t size) {
            const bool negative = micros < 0;
            const uint64_t magnitude = negative ? 0 - static_cast<uint64_t>(micros) : static_cast<uint64_t>(micros);
            const uint64_t total_seconds = magnitude / 1'000'000;
            const uint64_t frac = magnitude % 1'000'000;
            int n = std::snprintf(buf,
                                  size,
                                  "%s%02llu:%02llu:%02llu",
                                  negative ? "-" : "",
                                  static_cast<unsigned long long>(total_seconds / 3600),
                                  static_cast<unsigned long long>(total_seconds / 60 % 60),
                                  static_cast<unsigned long long>(total_seconds % 60));
            if (n <= 0) {
                return std::nullopt;
            }
            std::size_t pos = static_cast<std::size_t>(n);
            if (frac != 0) {
                n = std::snprintf(buf + pos, size - pos, ".%06llu", static_cast<unsigned long long>(frac));
                if (n <= 0) {
                    return std::nullopt;
                }
                pos += static_cast<std::size_t>(n);
            }
            return std::string_view{buf, pos};
        }

        template<typename Target>
            requires std::integral<Target> && (!std::same_as<Target, bool>)
        write_result_t write_integer_col(vector_t& dst,
                                         bm::rows_view rows,
                                         std::size_t col,
                                         std::size_t row_start,
                                         std::size_t dst_start,
                                         std::size_t count) {
            auto* out = dst.data<Target>();
            for (std::size_t r = 0; r < count; ++r) {
                const auto field = rows.at(row_start + r).at(col);
                switch (field.kind()) {
                    case bm::field_kind::null:
                        dst.set_null(dst_start + r, true);
                        break;
                    case bm::field_kind::int64: {
                        const auto value = field.as_int64();
                        if (!std::in_range<Target>(value)) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        out[dst_start + r] = static_cast<Target>(value);
                        break;
                    }
                    case bm::field_kind::uint64: {
                        const auto value = field.as_uint64();
                        if (!std::in_range<Target>(value)) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        out[dst_start + r] = static_cast<Target>(value);
                        break;
                    }
                    default:
                        return {write_status_t::fallback, row_start + r};
                }
            }
            return {};
        }

        template<typename PhysT>
        write_result_t write_decimal_phys(vector_t& dst,
                                          bm::rows_view rows,
                                          std::size_t col,
                                          std::size_t row_start,
                                          std::size_t dst_start,
                                          std::size_t count,
                                          uint8_t width,
                                          uint8_t scale) {
            auto* out = dst.data<PhysT>();
            for (std::size_t r = 0; r < count; ++r) {
                const auto field = rows.at(row_start + r).at(col);
                if (field.kind() == bm::field_kind::null) {
                    dst.set_null(dst_start + r, true);
                    continue;
                }
                if (field.kind() != bm::field_kind::string) {
                    return {write_status_t::fallback, row_start + r};
                }
                int128_t unscaled = 0;
                const auto outcome = components::casts::kernels::detail::parse_decimal(field.as_string(),
                                                                                       width,
                                                                                       scale,
                                                                                       &unscaled);
                if (outcome != parse_outcome::parsed) {
                    return {outcome == parse_outcome::out_of_range ? write_status_t::out_of_range
                                                                   : write_status_t::malformed,
                            row_start + r};
                }
                out[dst_start + r] = static_cast<PhysT>(unscaled);
            }
            return {};
        }

        write_result_t write_text_col(vector_t& dst,
                                      bm::rows_view rows,
                                      const bm::metadata& col_meta,
                                      std::size_t col,
                                      std::size_t row_start,
                                      std::size_t dst_start,
                                      std::size_t count) {
            auto* buf = ensure_string_buffer(dst);
            auto* out = dst.data<std::string_view>();
            const bool is_timestamp = col_meta.type() == bm::column_type::timestamp;
            char tmp[64];
            for (std::size_t r = 0; r < count; ++r) {
                const auto field = rows.at(row_start + r).at(col);
                switch (field.kind()) {
                    case bm::field_kind::null:
                        dst.set_null(dst_start + r, true);
                        break;
                    case bm::field_kind::string:
                        store_string(buf, out, dst_start + r, field.as_string());
                        break;
                    case bm::field_kind::blob: {
                        const auto blob = field.as_blob();
                        store_string(buf,
                                     out,
                                     dst_start + r,
                                     std::string_view{reinterpret_cast<const char*>(blob.data()), blob.size()});
                        break;
                    }
                    case bm::field_kind::int64: {
                        const auto res = std::to_chars(tmp, tmp + sizeof(tmp), field.as_int64());
                        if (res.ec != std::errc{}) {
                            return {write_status_t::malformed, row_start + r};
                        }
                        store_string(buf,
                                     out,
                                     dst_start + r,
                                     std::string_view{tmp, static_cast<std::size_t>(res.ptr - tmp)});
                        break;
                    }
                    case bm::field_kind::uint64: {
                        const auto res = std::to_chars(tmp, tmp + sizeof(tmp), field.as_uint64());
                        if (res.ec != std::errc{}) {
                            return {write_status_t::malformed, row_start + r};
                        }
                        store_string(buf,
                                     out,
                                     dst_start + r,
                                     std::string_view{tmp, static_cast<std::size_t>(res.ptr - tmp)});
                        break;
                    }
                    case bm::field_kind::float_: {
                        const auto res = std::to_chars(tmp, tmp + sizeof(tmp), field.as_float());
                        if (res.ec != std::errc{}) {
                            return {write_status_t::malformed, row_start + r};
                        }
                        store_string(buf,
                                     out,
                                     dst_start + r,
                                     std::string_view{tmp, static_cast<std::size_t>(res.ptr - tmp)});
                        break;
                    }
                    case bm::field_kind::double_: {
                        const auto res = std::to_chars(tmp, tmp + sizeof(tmp), field.as_double());
                        if (res.ec != std::errc{}) {
                            return {write_status_t::malformed, row_start + r};
                        }
                        store_string(buf,
                                     out,
                                     dst_start + r,
                                     std::string_view{tmp, static_cast<std::size_t>(res.ptr - tmp)});
                        break;
                    }
                    case bm::field_kind::date: {
                        const auto sv = format_date(field.as_date(), tmp, sizeof(tmp));
                        if (!sv) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        store_string(buf, out, dst_start + r, *sv);
                        break;
                    }
                    case bm::field_kind::datetime: {
                        const auto sv = format_datetime(field.as_datetime(), is_timestamp, tmp, sizeof(tmp));
                        if (!sv) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        store_string(buf, out, dst_start + r, *sv);
                        break;
                    }
                    case bm::field_kind::time: {
                        const auto sv = format_time(field.as_time().count(), tmp, sizeof(tmp));
                        if (!sv) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        store_string(buf, out, dst_start + r, *sv);
                        break;
                    }
                    default:
                        return {write_status_t::malformed, row_start + r};
                }
            }
            return {};
        }

        write_result_t write_column_slice(vector_t& dst,
                                          bm::rows_view rows,
                                          const bm::metadata& col_meta,
                                          const complex_logical_type& source_type,
                                          std::size_t col,
                                          std::size_t row_start,
                                          std::size_t dst_start,
                                          std::size_t count) {
            if (count == 0) {
                return {};
            }
            switch (dst.type().type()) {
                case logical_type::BOOLEAN: {
                    auto* out = dst.data<bool>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const auto field = rows.at(row_start + r).at(col);
                        if (field.kind() == bm::field_kind::null) {
                            dst.set_null(dst_start + r, true);
                        } else if (field.kind() == bm::field_kind::uint64) {
                            out[dst_start + r] = field.as_uint64() != 0;
                        } else if (field.kind() == bm::field_kind::int64) {
                            out[dst_start + r] = field.as_int64() != 0;
                        } else {
                            return {write_status_t::fallback, row_start + r};
                        }
                    }
                    return {};
                }
                case logical_type::TINYINT:
                    return write_integer_col<int8_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::SMALLINT:
                    return write_integer_col<int16_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::INTEGER:
                    return write_integer_col<int32_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::BIGINT:
                    return write_integer_col<int64_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::UTINYINT:
                    return write_integer_col<uint8_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::USMALLINT:
                    return write_integer_col<uint16_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::UINTEGER:
                    return write_integer_col<uint32_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::UBIGINT:
                    return write_integer_col<uint64_t>(dst, rows, col, row_start, dst_start, count);
                case logical_type::FLOAT: {
                    auto* out = dst.data<float>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const auto field = rows.at(row_start + r).at(col);
                        if (field.kind() == bm::field_kind::null) {
                            dst.set_null(dst_start + r, true);
                        } else if (field.kind() == bm::field_kind::float_) {
                            out[dst_start + r] = field.as_float();
                        } else {
                            return {write_status_t::fallback, row_start + r};
                        }
                    }
                    return {};
                }
                case logical_type::DOUBLE: {
                    auto* out = dst.data<double>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const auto field = rows.at(row_start + r).at(col);
                        if (field.kind() == bm::field_kind::null) {
                            dst.set_null(dst_start + r, true);
                        } else if (field.kind() == bm::field_kind::double_) {
                            out[dst_start + r] = field.as_double();
                        } else if (field.kind() == bm::field_kind::float_) {
                            out[dst_start + r] = static_cast<double>(field.as_float());
                        } else {
                            return {write_status_t::fallback, row_start + r};
                        }
                    }
                    return {};
                }
                case logical_type::DECIMAL: {
                    if (source_type.type() != logical_type::DECIMAL) {
                        return {write_status_t::fallback, row_start};
                    }
                    const auto* src_spec = source_type.extension_as<decimal_logical_type_extension>();
                    const auto* dst_spec = dst.type().extension_as<decimal_logical_type_extension>();
                    if (src_spec == nullptr || dst_spec == nullptr ||
                        src_spec->width() != dst_spec->width() ||
                        src_spec->scale() != dst_spec->scale()) {
                        return {write_status_t::fallback, row_start};
                    }
                    switch (dst.type().to_physical_type()) {
                        case physical_type::INT16:
                            return write_decimal_phys<int16_t>(dst,
                                                               rows,
                                                               col,
                                                               row_start,
                                                               dst_start,
                                                               count,
                                                               dst_spec->width(),
                                                               dst_spec->scale());
                        case physical_type::INT32:
                            return write_decimal_phys<int32_t>(dst,
                                                               rows,
                                                               col,
                                                               row_start,
                                                               dst_start,
                                                               count,
                                                               dst_spec->width(),
                                                               dst_spec->scale());
                        case physical_type::INT64:
                            return write_decimal_phys<int64_t>(dst,
                                                               rows,
                                                               col,
                                                               row_start,
                                                               dst_start,
                                                               count,
                                                               dst_spec->width(),
                                                               dst_spec->scale());
                        default:
                            return write_decimal_phys<int128_t>(dst,
                                                                rows,
                                                                col,
                                                                row_start,
                                                                dst_start,
                                                                count,
                                                                dst_spec->width(),
                                                                dst_spec->scale());
                    }
                }
                case logical_type::TEXT:
                case logical_type::STRING_LITERAL:
                    return write_text_col(dst, rows, col_meta, col, row_start, dst_start, count);
                case logical_type::DATE: {
                    auto* out = dst.data<core::date::date_t>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const auto field = rows.at(row_start + r).at(col);
                        if (field.kind() == bm::field_kind::null) {
                            dst.set_null(dst_start + r, true);
                            continue;
                        }
                        if (field.kind() != bm::field_kind::date) {
                            return {write_status_t::fallback, row_start + r};
                        }
                        const auto value = field.as_date();
                        const auto day = calendar_day(static_cast<int>(value.year()), value.month(), value.day());
                        if (!day) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        out[dst_start + r] = core::date::from_sys_days(*day);
                    }
                    return {};
                }
                case logical_type::TIMESTAMP: {
                    // Leave TIMESTAMP -> wall-clock conversion to cast_column_fallback so timezone applies.
                    if (col_meta.type() != bm::column_type::datetime) {
                        return {write_status_t::fallback, row_start};
                    }
                    auto* out = dst.data<core::date::timestamp_t>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const auto field = rows.at(row_start + r).at(col);
                        if (field.kind() == bm::field_kind::null) {
                            dst.set_null(dst_start + r, true);
                            continue;
                        }
                        if (field.kind() != bm::field_kind::datetime) {
                            return {write_status_t::fallback, row_start + r};
                        }
                        const auto micros = datetime_micros(field.as_datetime());
                        if (!micros) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        out[dst_start + r] = core::date::timestamp_t{*micros};
                    }
                    return {};
                }
                case logical_type::TIMESTAMP_TZ: {
                    // Leave DATETIME -> instant conversion to cast_column_fallback so timezone applies.
                    if (col_meta.type() != bm::column_type::timestamp) {
                        return {write_status_t::fallback, row_start};
                    }
                    auto* out = dst.data<core::date::timestamptz_t>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const auto field = rows.at(row_start + r).at(col);
                        if (field.kind() == bm::field_kind::null) {
                            dst.set_null(dst_start + r, true);
                            continue;
                        }
                        if (field.kind() != bm::field_kind::datetime) {
                            return {write_status_t::fallback, row_start + r};
                        }
                        const auto micros = datetime_micros(field.as_datetime());
                        if (!micros) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        out[dst_start + r] = core::date::timestamptz_t{*micros};
                    }
                    return {};
                }
                case logical_type::TIME: {
                    auto* out = dst.data<core::date::time_t>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const auto field = rows.at(row_start + r).at(col);
                        if (field.kind() == bm::field_kind::null) {
                            dst.set_null(dst_start + r, true);
                            continue;
                        }
                        if (field.kind() != bm::field_kind::time) {
                            return {write_status_t::fallback, row_start + r};
                        }
                        const auto micros = field.as_time().count();
                        if (micros < 0 || micros >= 86'400'000'000) {
                            return {write_status_t::out_of_range, row_start + r};
                        }
                        out[dst_start + r] = core::date::time_t{core::date::microseconds{micros}};
                    }
                    return {};
                }
                default:
                    return {write_status_t::fallback, row_start};
            }
        }

        core::error_t fill_page_column(std::pmr::memory_resource* resource,
                                       const components::casts::cast_registry_t& casts,
                                       std::string_view statement,
                                       data_chunk_t& page,
                                       bm::rows_view rows,
                                       const bm::metadata& col_meta,
                                       const complex_logical_type& source_type,
                                       std::size_t col,
                                       std::size_t row_start,
                                       std::size_t dst_start,
                                       std::size_t page_rows,
                                       std::size_t page_capacity,
                                       core::date::time_zone_t timezone,
                                       bool as_answered) {
            const auto res =
                write_column_slice(page.data[col], rows, col_meta, source_type, col, row_start, dst_start, page_rows);
            if (res.status == write_status_t::ok) {
                return core::error_t::no_error();
            }
            if (res.status == write_status_t::malformed || res.status == write_status_t::out_of_range) {
                return value_error(resource, col_meta.column_name(), res.bad_row, res.status);
            }
            if (as_answered) {
                return value_error(resource, col_meta.column_name(), res.bad_row, write_status_t::malformed);
            }

            // Convert this single page column to its wire type, then delegate to cast_registry_t.
            vector_t source(resource, source_type, std::max<std::uint64_t>(page_rows, 1));
            const auto src_res =
                write_column_slice(source, rows, col_meta, source_type, col, row_start, 0, page_rows);
            if (src_res.status != write_status_t::ok) {
                return value_error(resource,
                                   col_meta.column_name(),
                                   src_res.bad_row,
                                   src_res.status == write_status_t::out_of_range ? write_status_t::out_of_range
                                                                                  : write_status_t::malformed);
            }
            auto converted = cast_column_fallback(resource,
                                                  casts,
                                                  statement,
                                                  col,
                                                  page.data[col].type(),
                                                  timezone,
                                                  source,
                                                  page_rows);
            if (converted.has_error()) {
                return converted.error();
            }
            if (dst_start == 0 && page_rows == page_capacity) {
                page.data[col] = std::move(converted.value());
            } else {
                components::vector::vector_ops::copy(converted.value(), page.data[col], page_rows, 0, dst_start);
            }
            return core::error_t::no_error();
        }
    } // namespace

    core::result_wrapper_t<std::vector<data_chunk_t>>
    convert_results_to_pages(std::pmr::memory_resource* resource,
                             const components::casts::cast_registry_t& casts,
                             std::string_view statement,
                             const bm::results& results,
                             std::span<const complex_logical_type> target_types,
                             core::date::time_zone_t timezone,
                             bool as_answered) {
        OTX_ZONE_N("mysql::convert_results_to_pages");
        const auto& meta = results.meta();
        const auto rows = results.rows();
        const std::size_t ncols = meta.size();
        const std::size_t nrows = rows.size();

        if (!as_answered && ncols != target_types.size()) {
            return column_count_mismatch(resource, "MySQL", statement, ncols, target_types.size());
        }
        if (ncols == 0 || nrows == 0) {
            return std::vector<data_chunk_t>{};
        }

        std::pmr::vector<complex_logical_type> source_types{resource};
        source_types.reserve(ncols);
        for (const auto& column : meta) {
            auto type = column_type_from_meta(resource, column);
            if (type.has_error()) {
                return type.error();
            }
            source_types.emplace_back(std::move(type.value()));
        }

        const auto page_types = build_page_types(resource, target_types, source_types, as_answered);

        std::vector<data_chunk_t> pages;
        pages.reserve((nrows + DEFAULT_VECTOR_CAPACITY - 1) / DEFAULT_VECTOR_CAPACITY);

        for (std::size_t row_start = 0; row_start < nrows; row_start += DEFAULT_VECTOR_CAPACITY) {
            const std::size_t page_rows = std::min<std::size_t>(DEFAULT_VECTOR_CAPACITY, nrows - row_start);
            data_chunk_t page(resource, page_types, page_rows);
            page.set_cardinality(page_rows);
            for (std::size_t c = 0; c < ncols; ++c) {
                if (auto err = fill_page_column(resource,
                                                casts,
                                                statement,
                                                page,
                                                rows,
                                                meta[c],
                                                source_types[c],
                                                c,
                                                row_start,
                                                0,
                                                page_rows,
                                                page_rows,
                                                timezone,
                                                as_answered);
                    err.contains_error()) {
                    return std::move(err);
                }
            }
            pages.push_back(std::move(page));
        }
        return pages;
    }

    core::result_wrapper_t<complex_logical_type> results_to_struct(std::pmr::memory_resource* resource,
                                                                   const bm::results& results) {
        OTX_ZONE_N("mysql::results_to_struct");
        const auto& meta = results.meta();
        std::pmr::vector<complex_logical_type> fields{resource};
        fields.reserve(meta.size());
        for (const auto& column : meta) {
            auto type = column_type_from_meta(resource, column);
            if (type.has_error()) {
                return type.error();
            }
            fields.emplace_back(std::move(type.value()));
        }
        return complex_logical_type::create_struct("", std::move(fields));
    }

    mysql_stream_converter_t::mysql_stream_converter_t(std::pmr::memory_resource* resource,
                                                       const components::casts::cast_registry_t& casts,
                                                       std::string_view statement,
                                                       std::span<const complex_logical_type> target_types,
                                                       core::date::time_zone_t timezone,
                                                       bool as_answered)
        : resource_(resource)
        , casts_(casts)
        , statement_(statement)
        , target_types_(target_types)
        , timezone_(timezone)
        , as_answered_(as_answered)
        , source_types_(resource)
        , page_types_(resource) {}

    core::error_t mysql_stream_converter_t::init(bm::metadata_collection_view meta) {
        const std::size_t ncols = meta.size();
        if (!as_answered_ && ncols != target_types_.size()) {
            return column_count_mismatch(resource_, "MySQL", statement_, ncols, target_types_.size());
        }
        meta_.assign(meta.begin(), meta.end());
        source_types_.clear();
        source_types_.reserve(ncols);
        for (const auto& column : meta_) {
            auto type = column_type_from_meta(resource_, column);
            if (type.has_error()) {
                return type.error();
            }
            source_types_.emplace_back(std::move(type.value()));
        }
        page_types_ = build_page_types(resource_, target_types_, source_types_, as_answered_);
        return core::error_t::no_error();
    }

    core::error_t
    mysql_stream_converter_t::append_rows(const bm::rows_view& rows,
                                          otterstax::function_ref_t<bool(data_chunk_t)> on_page) {
        const std::size_t ncols = meta_.size();
        if (ncols == 0 || rows.empty()) {
            return core::error_t::no_error();
        }
        std::size_t row_start = 0;
        const std::size_t total = rows.size();
        while (row_start < total) {
            if (!current_page_) {
                current_page_.emplace(resource_, page_types_, DEFAULT_VECTOR_CAPACITY);
                current_rows_ = 0;
            }
            const std::size_t space = DEFAULT_VECTOR_CAPACITY - current_rows_;
            const std::size_t take = std::min<std::size_t>(space, total - row_start);
            for (std::size_t c = 0; c < ncols; ++c) {
                if (auto err = fill_page_column(resource_,
                                                casts_,
                                                statement_,
                                                *current_page_,
                                                rows,
                                                meta_[c],
                                                source_types_[c],
                                                c,
                                                row_start,
                                                current_rows_,
                                                take,
                                                DEFAULT_VECTOR_CAPACITY,
                                                timezone_,
                                                as_answered_);
                    err.contains_error()) {
                    return err;
                }
            }
            current_rows_ += take;
            row_start += take;
            if (current_rows_ == DEFAULT_VECTOR_CAPACITY) {
                current_page_->set_cardinality(DEFAULT_VECTOR_CAPACITY);
                data_chunk_t ready = std::move(*current_page_);
                current_page_.reset();
                current_rows_ = 0;
                if (!on_page(std::move(ready))) {
                    return core::error_t::no_error();
                }
            }
        }
        return core::error_t::no_error();
    }

    std::optional<data_chunk_t> mysql_stream_converter_t::flush() {
        if (!current_page_ || current_rows_ == 0) {
            current_page_.reset();
            current_rows_ = 0;
            return std::nullopt;
        }
        current_page_->set_cardinality(current_rows_);
        data_chunk_t tail = std::move(*current_page_);
        current_page_.reset();
        current_rows_ = 0;
        return tail;
    }
} // namespace otterstax::backends::mysql
