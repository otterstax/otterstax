// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/clickhouse/chunk_converter.hpp"

#include "backends/common/cast_fallback.hpp"
#include "backends/common/converter_utils.hpp"
#include "utility/tracy_profiler.hpp"

#include <components/types/uuid.hpp>
#include <components/vector/vector.hpp>
#include <components/vector/vector_buffer.hpp>
#include <core/date/date_types.hpp>

#include <arpa/inet.h>
#include <netinet/in.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <concepts>
#include <cstdio>
#include <cstring>
#include <utility>

#include <clickhouse/columns/array.h>
#include <clickhouse/columns/date.h>
#include <clickhouse/columns/decimal.h>
#include <clickhouse/columns/enum.h>
#include <clickhouse/columns/ip4.h>
#include <clickhouse/columns/ip6.h>
#include <clickhouse/columns/lowcardinality.h>
#include <clickhouse/columns/nullable.h>
#include <clickhouse/columns/numeric.h>
#include <clickhouse/columns/string.h>
#include <clickhouse/columns/time.h>
#include <clickhouse/columns/tuple.h>
#include <clickhouse/columns/uuid.h>
#include <clickhouse/types/type_parser.h>

namespace otterstax::backends::clickhouse {
    namespace {
        namespace ch = ::clickhouse;
        using components::types::complex_logical_type;
        using components::types::logical_type;
        using components::types::physical_type;
        using components::vector::data_chunk_t;
        using components::vector::DEFAULT_VECTOR_CAPACITY;
        using components::vector::list_vector_buffer_t;
        using components::vector::string_vector_buffer_t;
        using components::vector::vector_t;

        using declared_types_t = std::vector<std::optional<std::string>>;

        constexpr int64_t k_seconds_per_day = 86400;
        constexpr int64_t k_engine_epoch_day = 10957;
        constexpr int64_t k_engine_epoch_second = 946'684'800;
        constexpr int64_t k_first_four_digit_year_day =
            std::chrono::sys_days{std::chrono::year{0} / std::chrono::January / 1}.time_since_epoch().count();
        constexpr int64_t k_last_four_digit_year_day =
            std::chrono::sys_days{std::chrono::year{9999} / std::chrono::December / 31}.time_since_epoch().count();

        enum class write_status_t : std::uint8_t
        {
            ok,
            fallback,
            unreadable
        };

        struct write_result_t {
            write_status_t status{write_status_t::ok};
            std::size_t bad_row{0};
        };

        struct block_span_t {
            const ch::Block* block{nullptr};
            std::size_t offset{0};
            std::size_t count{0};
            std::size_t result_offset{0};
        };

        struct unwrapped_column_t {
            ch::ColumnRef column;
            const ch::ColumnUInt8* nulls{nullptr};
            bool failed{false};
        };

        core::error_t make_error(std::pmr::memory_resource* resource,
                                 core::error_code_t code,
                                 std::string_view what) {
            return core::error_t{code, std::pmr::string{what.data(), what.size(), resource}};
        }

        ch::Type::Code base_type_code(const ch::TypeRef& type) {
            if (type->GetCode() == ch::Type::Nullable) {
                return type->As<ch::NullableType>()->GetNestedType()->GetCode();
            }
            return type->GetCode();
        }

        logical_type ch_code_to_logical(ch::Type::Code code) {
            using c = ch::Type;
            switch (code) {
                case c::Int8:
                    return logical_type::TINYINT;
                case c::Int16:
                    return logical_type::SMALLINT;
                case c::Int32:
                    return logical_type::INTEGER;
                case c::Int64:
                    return logical_type::BIGINT;
                case c::UInt8:
                    return logical_type::UTINYINT;
                case c::UInt16:
                    return logical_type::USMALLINT;
                case c::UInt32:
                    return logical_type::UINTEGER;
                case c::UInt64:
                    return logical_type::UBIGINT;
                case c::Float32:
                    return logical_type::FLOAT;
                case c::Float64:
                    return logical_type::DOUBLE;
                case c::Date:
                case c::Date32:
                    return logical_type::DATE;
                case c::DateTime:
                case c::DateTime64:
                    return logical_type::TIMESTAMP_TZ;
                case c::UUID:
                    return logical_type::UUID;
                default:
                    return logical_type::TEXT;
            }
        }

        logical_type primitive_name_to_logical(std::string_view name) {
            if (name == "Int8") {
                return logical_type::TINYINT;
            }
            if (name == "Int16") {
                return logical_type::SMALLINT;
            }
            if (name == "Int32") {
                return logical_type::INTEGER;
            }
            if (name == "Int64") {
                return logical_type::BIGINT;
            }
            if (name == "UInt8") {
                return logical_type::UTINYINT;
            }
            if (name == "UInt16") {
                return logical_type::USMALLINT;
            }
            if (name == "UInt32") {
                return logical_type::UINTEGER;
            }
            if (name == "UInt64") {
                return logical_type::UBIGINT;
            }
            if (name == "Float32") {
                return logical_type::FLOAT;
            }
            if (name == "Float64") {
                return logical_type::DOUBLE;
            }
            if (name == "Bool") {
                return logical_type::BOOLEAN;
            }
            if (name == "Date" || name == "Date32") {
                return logical_type::DATE;
            }
            if (name == "DateTime" || name == "DateTime64") {
                return logical_type::TIMESTAMP_TZ;
            }
            if (name == "UUID") {
                return logical_type::UUID;
            }
            return logical_type::TEXT;
        }

        std::optional<std::pair<long long, long long>> decimal_spec(const ch::TypeAst& ast) {
            using c = ch::Type;
            auto number = [&ast](std::size_t i) -> std::optional<long long> {
                if (i >= ast.elements.size() || ast.elements[i].meta != ch::TypeAst::Number) {
                    return std::nullopt;
                }
                return ast.elements[i].value;
            };
            switch (ast.code) {
                case c::Decimal: {
                    auto precision = number(0);
                    auto scale = number(1);
                    if (!precision || !scale) {
                        return std::nullopt;
                    }
                    return std::make_pair(*precision, *scale);
                }
                case c::Decimal32:
                case c::Decimal64:
                case c::Decimal128: {
                    auto scale = number(0);
                    if (!scale) {
                        return std::nullopt;
                    }
                    const long long precision = ast.code == c::Decimal32 ? 9 : ast.code == c::Decimal64 ? 18 : 38;
                    return std::make_pair(precision, *scale);
                }
                default:
                    return std::nullopt;
            }
        }

        complex_logical_type decimal_or_text(std::pmr::memory_resource* resource,
                                             const ch::TypeAst& ast,
                                             const std::string& alias) {
            if (const auto spec = decimal_spec(ast)) {
                if (auto decimal = make_decimal_type(resource, spec->first, spec->second, alias)) {
                    return std::move(*decimal);
                }
            }
            return {logical_type::TEXT, alias};
        }

        std::vector<std::pair<std::string, std::string>> split_named_tuple_fields(const std::string& inner) {
            std::vector<std::pair<std::string, std::string>> out;
            int depth = 0;
            std::size_t start = 0;
            auto emit = [&](std::size_t end) {
                std::string field = inner.substr(start, end - start);
                const std::size_t a = field.find_first_not_of(" \t");
                const std::size_t b = field.find_last_not_of(" \t");
                if (a == std::string::npos) {
                    return;
                }
                field = field.substr(a, b - a + 1);
                int d = 0;
                std::size_t sp = std::string::npos;
                for (std::size_t i = 0; i < field.size(); ++i) {
                    if (field[i] == '(') {
                        ++d;
                    } else if (field[i] == ')') {
                        --d;
                    } else if ((field[i] == ' ' || field[i] == '\t') && d == 0) {
                        sp = i;
                        break;
                    }
                }
                if (sp == std::string::npos) {
                    out.emplace_back("", std::move(field));
                } else {
                    std::string name = field.substr(0, sp);
                    std::string type = field.substr(sp + 1);
                    const std::size_t ta = type.find_first_not_of(" \t");
                    if (ta != std::string::npos) {
                        type = type.substr(ta);
                    }
                    out.emplace_back(std::move(name), std::move(type));
                }
            };
            for (std::size_t i = 0; i < inner.size(); ++i) {
                if (inner[i] == '(') {
                    ++depth;
                } else if (inner[i] == ')') {
                    --depth;
                } else if (inner[i] == ',' && depth == 0) {
                    emit(i);
                    start = i + 1;
                }
            }
            if (start < inner.size()) {
                emit(inner.size());
            }
            return out;
        }

        std::string strip_wrapper(const std::string& s, const std::string& wrapper) {
            if (s.size() < wrapper.size() + 2) {
                return {};
            }
            if (s.compare(0, wrapper.size(), wrapper) != 0) {
                return {};
            }
            if (s[wrapper.size()] != '(' || s.back() != ')') {
                return {};
            }
            return s.substr(wrapper.size() + 1, s.size() - wrapper.size() - 2);
        }

        complex_logical_type build_from_named_string(std::pmr::memory_resource* resource,
                                                     const std::string& type_str,
                                                     const std::string& alias) {
            const std::size_t a = type_str.find_first_not_of(" \t");
            const std::size_t b = type_str.find_last_not_of(" \t");
            if (a == std::string::npos) {
                return {logical_type::TEXT, alias};
            }
            const std::string s = type_str.substr(a, b - a + 1);
            if (auto inner = strip_wrapper(s, "Nullable"); !inner.empty()) {
                return build_from_named_string(resource, inner, alias);
            }
            if (auto inner = strip_wrapper(s, "LowCardinality"); !inner.empty()) {
                return build_from_named_string(resource, inner, alias);
            }
            if (auto inner = strip_wrapper(s, "SimpleAggregateFunction"); !inner.empty()) {
                auto arguments = split_named_tuple_fields(inner);
                if (arguments.size() < 2) {
                    return {logical_type::TEXT, alias};
                }
                return build_from_named_string(resource, arguments.back().second, alias);
            }
            if (auto inner = strip_wrapper(s, "Array"); !inner.empty()) {
                auto child = build_from_named_string(resource, inner, "");
                return complex_logical_type::create_list(child, alias);
            }
            if (auto inner = strip_wrapper(s, "Tuple"); !inner.empty()) {
                auto fields = split_named_tuple_fields(inner);
                std::pmr::vector<complex_logical_type> out_fields(resource);
                out_fields.reserve(fields.size());
                std::size_t pos_idx = 0;
                for (auto& [name, sub_type] : fields) {
                    std::string field_name = name.empty() ? ("_" + std::to_string(++pos_idx)) : name;
                    out_fields.emplace_back(build_from_named_string(resource, sub_type, field_name));
                }
                return complex_logical_type::create_struct(alias.empty() ? "tuple_t" : (alias + "_t"),
                                                           out_fields,
                                                           alias);
            }
            const std::size_t paren = s.find('(');
            const std::string base = (paren == std::string::npos) ? s : s.substr(0, paren);
            if (base == "Decimal" || base == "Decimal32" || base == "Decimal64" || base == "Decimal128") {
                const ch::TypeAst* ast = ch::ParseTypeName(s);
                if (ast == nullptr) {
                    return {logical_type::TEXT, alias};
                }
                return decimal_or_text(resource, *ast, alias);
            }
            return {primitive_name_to_logical(base), alias};
        }

        complex_logical_type ast_to_complex_type(std::pmr::memory_resource* resource,
                                                 const ch::TypeAst& ast,
                                                 const std::string& alias) {
            using meta = ch::TypeAst::Meta;
            switch (ast.meta) {
                case meta::Array:
                    if (ast.elements.empty()) {
                        return {logical_type::TEXT, alias};
                    }
                    return complex_logical_type::create_list(ast_to_complex_type(resource, ast.elements[0], ""), alias);
                case meta::Tuple: {
                    std::pmr::vector<complex_logical_type> fields(resource);
                    fields.reserve(ast.elements.size());
                    std::size_t idx = 0;
                    for (const auto& elem : ast.elements) {
                        std::string field_name = elem.name.empty() ? ("_" + std::to_string(++idx)) : elem.name;
                        fields.emplace_back(ast_to_complex_type(resource, elem, field_name));
                    }
                    return complex_logical_type::create_struct(alias.empty() ? "tuple_t" : (alias + "_t"),
                                                               fields,
                                                               alias);
                }
                case meta::Nullable:
                case meta::LowCardinality:
                    if (ast.elements.empty()) {
                        return {logical_type::TEXT, alias};
                    }
                    return ast_to_complex_type(resource, ast.elements[0], alias);
                case meta::Enum:
                    return {logical_type::TEXT, alias};
                default:
                    if (decimal_spec(ast)) {
                        return decimal_or_text(resource, ast, alias);
                    }
                    return {ch_code_to_logical(ast.code), alias};
            }
        }

        complex_logical_type wire_type(std::pmr::memory_resource* resource, const ch::Block& block, std::size_t col) {
            const std::string col_name = block.GetColumnName(col);
            const auto type_ref = block[col]->Type();
            const ch::TypeAst* ast = ch::ParseTypeName(type_ref->GetName());
            if (ast == nullptr) {
                return {ch_code_to_logical(base_type_code(type_ref)), col_name};
            }
            return ast_to_complex_type(resource, *ast, col_name);
        }

        bool represents(const complex_logical_type& declared, const complex_logical_type& wire) {
            if (declared.type() == logical_type::BOOLEAN) {
                return wire.type() == logical_type::UTINYINT;
            }
            if (declared.type() != wire.type()) {
                return false;
            }
            if (declared.type() == logical_type::DECIMAL) {
                return declared == wire;
            }
            if (declared.type() == logical_type::STRUCT) {
                const auto& df = declared.child_types();
                const auto& wf = wire.child_types();
                if (df.size() != wf.size()) {
                    return false;
                }
                for (std::size_t i = 0; i < df.size(); ++i) {
                    if (!represents(df[i], wf[i])) {
                        return false;
                    }
                }
                return true;
            }
            if (declared.type() == logical_type::LIST) {
                return represents(declared.child_type(), wire.child_type());
            }
            return true;
        }

        const std::string* declared_string(const declared_types_t& declared_types, std::size_t col) {
            return col < declared_types.size() && declared_types[col] ? &*declared_types[col] : nullptr;
        }

        complex_logical_type column_type(std::pmr::memory_resource* resource,
                                         const ch::Block& block,
                                         std::size_t col,
                                         const declared_types_t& declared_types) {
            auto wire = wire_type(resource, block, col);
            if (const std::string* named = declared_string(declared_types, col)) {
                auto declared = build_from_named_string(resource, *named, block.GetColumnName(col));
                if (represents(declared, wire)) {
                    return declared;
                }
            }
            return wire;
        }

        unwrapped_column_t unwrap_nullable(const ch::ColumnRef& col) {
            if (col->Type()->GetCode() != ch::Type::Nullable) {
                return {col, nullptr, false};
            }
            const auto nullable = col->As<ch::ColumnNullable>();
            if (!nullable) {
                return {nullptr, nullptr, true};
            }
            const auto nulls = nullable->Nulls()->As<ch::ColumnUInt8>();
            if (!nulls) {
                return {nullptr, nullptr, true};
            }
            return {nullable->Nested(), nulls.get(), false};
        }

        std::optional<int64_t> ticks_per_second(std::size_t precision) {
            if (precision > 9) {
                return std::nullopt;
            }
            int64_t scale = 1;
            for (std::size_t i = 0; i < precision; ++i) {
                scale *= 10;
            }
            return scale;
        }

        std::size_t format_epoch_day(int32_t day_number, char* buf, std::size_t size) {
            const std::chrono::year_month_day ymd{std::chrono::sys_days{std::chrono::days{day_number}}};
            const int n = std::snprintf(buf,
                                        size,
                                        "%04d-%02u-%02u",
                                        static_cast<int>(ymd.year()),
                                        static_cast<unsigned>(ymd.month()),
                                        static_cast<unsigned>(ymd.day()));
            return n > 0 ? static_cast<std::size_t>(n) : 0;
        }

        std::size_t append_fraction(char* buf, std::size_t pos, std::size_t size, int64_t fraction, std::size_t prec) {
            if (prec == 0) {
                return pos;
            }
            const int n = std::snprintf(buf + pos,
                                        size - pos,
                                        ".%0*lld",
                                        static_cast<int>(prec),
                                        static_cast<long long>(fraction));
            return n > 0 ? pos + static_cast<std::size_t>(n) : pos;
        }

        std::optional<std::string_view> format_epoch(int64_t ticks, std::size_t precision, char* buf, std::size_t size) {
            const auto scale = ticks_per_second(precision);
            if (!scale.has_value()) {
                return std::nullopt;
            }
            int64_t seconds = ticks / *scale;
            int64_t fraction = ticks % *scale;
            if (fraction < 0) {
                fraction += *scale;
                --seconds;
            }
            int64_t days = seconds / k_seconds_per_day;
            int64_t second_of_day = seconds % k_seconds_per_day;
            if (second_of_day < 0) {
                second_of_day += k_seconds_per_day;
                --days;
            }
            if (days < k_first_four_digit_year_day || days > k_last_four_digit_year_day) {
                return std::nullopt;
            }
            std::size_t pos = format_epoch_day(static_cast<int32_t>(days), buf, size);
            const int n = std::snprintf(buf + pos,
                                        size - pos,
                                        " %02d:%02d:%02d",
                                        static_cast<int>(second_of_day / 3600),
                                        static_cast<int>(second_of_day / 60 % 60),
                                        static_cast<int>(second_of_day % 60));
            if (n <= 0) {
                return std::nullopt;
            }
            pos = append_fraction(buf, pos + static_cast<std::size_t>(n), size, fraction, precision);
            return std::string_view{buf, pos};
        }

        std::optional<std::string_view> format_time(int64_t ticks, std::size_t precision, char* buf, std::size_t size) {
            const auto scale = ticks_per_second(precision);
            if (!scale.has_value()) {
                return std::nullopt;
            }
            const bool negative = ticks < 0;
            const uint64_t magnitude = negative ? 0 - static_cast<uint64_t>(ticks) : static_cast<uint64_t>(ticks);
            const uint64_t seconds = magnitude / static_cast<uint64_t>(*scale);
            const int n = std::snprintf(buf,
                                        size,
                                        "%s%02llu:%02llu:%02llu",
                                        negative ? "-" : "",
                                        static_cast<unsigned long long>(seconds / 3600),
                                        static_cast<unsigned long long>(seconds / 60 % 60),
                                        static_cast<unsigned long long>(seconds % 60));
            if (n <= 0) {
                return std::nullopt;
            }
            const std::size_t pos = append_fraction(buf,
                                                    static_cast<std::size_t>(n),
                                                    size,
                                                    static_cast<int64_t>(magnitude % static_cast<uint64_t>(*scale)),
                                                    precision);
            return std::string_view{buf, pos};
        }

        std::string_view format_unscaled(bool negative, absl::uint128 magnitude, std::size_t scale, char* buf) {
            char rev[64];
            std::size_t len = 0;
            do {
                rev[len++] = static_cast<char>('0' + absl::Uint128Low64(magnitude % 10));
                magnitude /= 10;
            } while (magnitude != 0 && len < sizeof(rev));
            while (len <= scale && len < sizeof(rev)) {
                rev[len++] = '0';
            }
            std::size_t out = 0;
            if (negative) {
                buf[out++] = '-';
            }
            for (std::size_t i = len; i-- > 0;) {
                buf[out++] = rev[i];
                if (i == scale && scale > 0) {
                    buf[out++] = '.';
                }
            }
            return std::string_view{buf, out};
        }

        std::string_view format_decimal(ch::Int128 unscaled, std::size_t scale, char* buf) {
            const bool negative = unscaled < 0;
            const absl::uint128 magnitude =
                negative ? -static_cast<absl::uint128>(unscaled) : static_cast<absl::uint128>(unscaled);
            return format_unscaled(negative, magnitude, scale, buf);
        }

        // clickhouse-cpp's pair: the first eight bytes, then the last eight.
        components::types::uint128_t uuid_value(const ch::UUID& u) noexcept {
            return absl::MakeUint128(u.first, u.second);
        }

        template<typename T>
        concept scalar_numeric_c = std::integral<T> || std::floating_point<T>;

        template<scalar_numeric_c Src, typename Dst>
            requires scalar_numeric_c<Dst>
        write_result_t write_numeric_col(vector_t& dst,
                                         const ch::ColumnVector<Src>& src,
                                         const ch::ColumnUInt8* nulls,
                                         std::size_t src_offset,
                                         std::size_t dst_offset,
                                         std::size_t count) {
            auto* out = dst.data<Dst>() + dst_offset;
            if constexpr (std::same_as<Src, Dst>) {
                if (nulls == nullptr) {
                    if (count > 0) {
                        std::memcpy(out, &src.At(src_offset), count * sizeof(Dst));
                    }
                    return {};
                }
                for (std::size_t r = 0; r < count; ++r) {
                    if (nulls->At(src_offset + r) != 0) {
                        dst.set_null(dst_offset + r, true);
                    } else {
                        out[r] = src.At(src_offset + r);
                    }
                }
                return {};
            } else if constexpr (std::integral<Src> && std::integral<Dst>) {
                constexpr bool safe_widen = std::in_range<Dst>(std::numeric_limits<Src>::min()) &&
                                            std::in_range<Dst>(std::numeric_limits<Src>::max());
                if constexpr (safe_widen) {
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                        } else {
                            out[r] = static_cast<Dst>(src.At(src_offset + r));
                        }
                    }
                } else {
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        const Src value = src.At(src_offset + r);
                        if (!std::in_range<Dst>(value)) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        out[r] = static_cast<Dst>(value);
                    }
                }
                return {};
            } else {
                for (std::size_t r = 0; r < count; ++r) {
                    if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                        dst.set_null(dst_offset + r, true);
                    } else {
                        out[r] = static_cast<Dst>(src.At(src_offset + r));
                    }
                }
                return {};
            }
        }

        template<std::integral Target>
        write_result_t write_integer_col(vector_t& dst,
                                         const ch::ColumnRef& col,
                                         ch::Type::Code code,
                                         const ch::ColumnUInt8* nulls,
                                         std::size_t src_offset,
                                         std::size_t dst_offset,
                                         std::size_t count) {
            using c = ch::Type;
            switch (code) {
                case c::Int8:
                    return write_numeric_col<int8_t, Target>(dst, *col->As<ch::ColumnInt8>(), nulls, src_offset, dst_offset, count);
                case c::Int16:
                    return write_numeric_col<int16_t, Target>(dst, *col->As<ch::ColumnInt16>(), nulls, src_offset, dst_offset, count);
                case c::Int32:
                    return write_numeric_col<int32_t, Target>(dst, *col->As<ch::ColumnInt32>(), nulls, src_offset, dst_offset, count);
                case c::Int64:
                    return write_numeric_col<int64_t, Target>(dst, *col->As<ch::ColumnInt64>(), nulls, src_offset, dst_offset, count);
                case c::UInt8:
                    return write_numeric_col<uint8_t, Target>(dst, *col->As<ch::ColumnUInt8>(), nulls, src_offset, dst_offset, count);
                case c::UInt16:
                    return write_numeric_col<uint16_t, Target>(dst, *col->As<ch::ColumnUInt16>(), nulls, src_offset, dst_offset, count);
                case c::UInt32:
                    return write_numeric_col<uint32_t, Target>(dst, *col->As<ch::ColumnUInt32>(), nulls, src_offset, dst_offset, count);
                case c::UInt64:
                    return write_numeric_col<uint64_t, Target>(dst, *col->As<ch::ColumnUInt64>(), nulls, src_offset, dst_offset, count);
                default:
                    return {write_status_t::fallback, src_offset};
            }
        }

        template<typename StringCol, typename TextBuf>
        write_result_t write_string_col(vector_t& dst,
                                        const StringCol& src,
                                        const ch::ColumnUInt8* nulls,
                                        std::size_t src_offset,
                                        std::size_t dst_offset,
                                        std::size_t count,
                                        TextBuf* buf) {
            auto* out = dst.data<std::string_view>() + dst_offset;
            for (std::size_t r = 0; r < count; ++r) {
                if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                    dst.set_null(dst_offset + r, true);
                } else {
                    store_string(buf, out, r, src.At(src_offset + r));
                }
            }
            return {};
        }

        template<typename NumCol>
        write_result_t write_number_text_col(vector_t& dst,
                                             const NumCol& src,
                                             const ch::ColumnUInt8* nulls,
                                             std::size_t src_offset,
                                             std::size_t dst_offset,
                                             std::size_t count,
                                             string_vector_buffer_t* buf) {
            auto* out = dst.data<std::string_view>() + dst_offset;
            char tmp[64];
            for (std::size_t r = 0; r < count; ++r) {
                if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                    dst.set_null(dst_offset + r, true);
                    continue;
                }
                const auto res = std::to_chars(tmp, tmp + sizeof(tmp), src.At(src_offset + r));
                if (res.ec != std::errc{}) {
                    return {write_status_t::unreadable, src_offset + r};
                }
                store_string(buf, out, r, std::string_view{tmp, static_cast<std::size_t>(res.ptr - tmp)});
            }
            return {};
        }

        template<typename EnumCol>
        write_result_t write_enum_text_col(vector_t& dst,
                                           const EnumCol& src,
                                           const ch::ColumnUInt8* nulls,
                                           std::size_t src_offset,
                                           std::size_t dst_offset,
                                           std::size_t count,
                                           string_vector_buffer_t* buf) {
            auto* out = dst.data<std::string_view>() + dst_offset;
            const auto enum_type = src.Type()->template As<ch::EnumType>();
            for (std::size_t r = 0; r < count; ++r) {
                if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                    dst.set_null(dst_offset + r, true);
                    continue;
                }
                if (!enum_type->HasEnumValue(src.At(src_offset + r))) {
                    return {write_status_t::unreadable, src_offset + r};
                }
                store_string(buf, out, r, src.NameAt(src_offset + r));
            }
            return {};
        }

        template<typename PhysT>
        void write_decimal_phys(vector_t& dst,
                                const ch::ColumnDecimal& src,
                                const ch::ColumnUInt8* nulls,
                                std::size_t src_offset,
                                std::size_t dst_offset,
                                std::size_t count) {
            auto* out = dst.data<PhysT>() + dst_offset;
            for (std::size_t r = 0; r < count; ++r) {
                if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                    dst.set_null(dst_offset + r, true);
                } else {
                    out[r] = static_cast<PhysT>(src.At(src_offset + r));
                }
            }
        }

        write_result_t write_text_col(vector_t& dst,
                                      const ch::ColumnRef& col,
                                      ch::Type::Code code,
                                      const ch::ColumnUInt8* nulls,
                                      std::size_t src_offset,
                                      std::size_t dst_offset,
                                      std::size_t count) {
            using c = ch::Type;
            auto* buf = ensure_string_buffer(dst);
            auto* out = dst.data<std::string_view>() + dst_offset;
            switch (code) {
                case c::String:
                    return write_string_col(dst, *col->As<ch::ColumnString>(), nulls, src_offset, dst_offset, count, buf);
                case c::FixedString:
                    return write_string_col(dst, *col->As<ch::ColumnFixedString>(), nulls, src_offset, dst_offset, count, buf);
                case c::Int8:
                    return write_number_text_col(dst, *col->As<ch::ColumnInt8>(), nulls, src_offset, dst_offset, count, buf);
                case c::Int16:
                    return write_number_text_col(dst, *col->As<ch::ColumnInt16>(), nulls, src_offset, dst_offset, count, buf);
                case c::Int32:
                    return write_number_text_col(dst, *col->As<ch::ColumnInt32>(), nulls, src_offset, dst_offset, count, buf);
                case c::Int64:
                    return write_number_text_col(dst, *col->As<ch::ColumnInt64>(), nulls, src_offset, dst_offset, count, buf);
                case c::UInt8:
                    return write_number_text_col(dst, *col->As<ch::ColumnUInt8>(), nulls, src_offset, dst_offset, count, buf);
                case c::UInt16:
                    return write_number_text_col(dst, *col->As<ch::ColumnUInt16>(), nulls, src_offset, dst_offset, count, buf);
                case c::UInt32:
                    return write_number_text_col(dst, *col->As<ch::ColumnUInt32>(), nulls, src_offset, dst_offset, count, buf);
                case c::UInt64:
                    return write_number_text_col(dst, *col->As<ch::ColumnUInt64>(), nulls, src_offset, dst_offset, count, buf);
                case c::Float32:
                    return write_number_text_col(dst, *col->As<ch::ColumnFloat32>(), nulls, src_offset, dst_offset, count, buf);
                case c::Float64:
                    return write_number_text_col(dst, *col->As<ch::ColumnFloat64>(), nulls, src_offset, dst_offset, count, buf);
                case c::Date: {
                    const auto src = col->As<ch::ColumnDate>();
                    char tmp[32];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        const auto n = format_epoch_day(static_cast<int32_t>(src->RawAt(src_offset + r)), tmp, sizeof(tmp));
                        store_string(buf, out, r, std::string_view{tmp, n});
                    }
                    return {};
                }
                case c::Date32: {
                    const auto src = col->As<ch::ColumnDate32>();
                    char tmp[32];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        const int32_t days = src->RawAt(src_offset + r);
                        if (days < k_first_four_digit_year_day || days > k_last_four_digit_year_day) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        const auto n = format_epoch_day(days, tmp, sizeof(tmp));
                        store_string(buf, out, r, std::string_view{tmp, n});
                    }
                    return {};
                }
                case c::DateTime: {
                    const auto src = col->As<ch::ColumnDateTime>();
                    char tmp[64];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        auto sv = format_epoch(src->RawAt(src_offset + r), 0, tmp, sizeof(tmp));
                        if (!sv.has_value()) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        store_string(buf, out, r, *sv);
                    }
                    return {};
                }
                case c::DateTime64: {
                    const auto src = col->As<ch::ColumnDateTime64>();
                    const std::size_t prec = src->GetPrecision();
                    char tmp[64];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        auto sv = format_epoch(src->At(src_offset + r), prec, tmp, sizeof(tmp));
                        if (!sv.has_value()) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        store_string(buf, out, r, *sv);
                    }
                    return {};
                }
                case c::Time: {
                    const auto src = col->As<ch::ColumnTime>();
                    char tmp[64];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        auto sv = format_time(src->At(src_offset + r), 0, tmp, sizeof(tmp));
                        if (!sv.has_value()) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        store_string(buf, out, r, *sv);
                    }
                    return {};
                }
                case c::Time64: {
                    const auto src = col->As<ch::ColumnTime64>();
                    const std::size_t prec = src->GetPrecision();
                    char tmp[64];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        auto sv = format_time(src->At(src_offset + r), prec, tmp, sizeof(tmp));
                        if (!sv.has_value()) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        store_string(buf, out, r, *sv);
                    }
                    return {};
                }
                case c::Decimal:
                case c::Decimal32:
                case c::Decimal64:
                case c::Decimal128: {
                    const auto src = col->As<ch::ColumnDecimal>();
                    const std::size_t scale = src->GetScale();
                    char tmp[96];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        store_string(buf, out, r, format_decimal(src->At(src_offset + r), scale, tmp));
                    }
                    return {};
                }
                case c::Int128: {
                    const auto src = col->As<ch::ColumnInt128>();
                    char tmp[96];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        store_string(buf, out, r, format_decimal(src->At(src_offset + r), 0, tmp));
                    }
                    return {};
                }
                case c::UInt128: {
                    const auto src = col->As<ch::ColumnUInt128>();
                    char tmp[96];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        store_string(buf, out, r, format_unscaled(false, src->At(src_offset + r), 0, tmp));
                    }
                    return {};
                }
                case c::Enum8:
                    return write_enum_text_col(dst, *col->As<ch::ColumnEnum8>(), nulls, src_offset, dst_offset, count, buf);
                case c::Enum16:
                    return write_enum_text_col(dst, *col->As<ch::ColumnEnum16>(), nulls, src_offset, dst_offset, count, buf);
                case c::IPv4: {
                    const auto src = col->As<ch::ColumnIPv4>();
                    char tmp[INET_ADDRSTRLEN];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        const in_addr addr = src->At(src_offset + r);
                        if (inet_ntop(AF_INET, &addr, tmp, sizeof(tmp)) == nullptr) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        store_string(buf, out, r, std::string_view{tmp, std::strlen(tmp)});
                    }
                    return {};
                }
                case c::IPv6: {
                    const auto src = col->As<ch::ColumnIPv6>();
                    char tmp[INET6_ADDRSTRLEN];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        const in6_addr addr = src->At(src_offset + r);
                        if (inet_ntop(AF_INET6, &addr, tmp, sizeof(tmp)) == nullptr) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        store_string(buf, out, r, std::string_view{tmp, std::strlen(tmp)});
                    }
                    return {};
                }
                case c::UUID: {
                    const auto src = col->As<ch::ColumnUUID>();
                    char tmp[components::types::UUID_TEXT_SIZE];
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            continue;
                        }
                        components::types::write_uuid(uuid_value(src->At(src_offset + r)), tmp);
                        store_string(buf, out, r, std::string_view{tmp, sizeof(tmp)});
                    }
                    return {};
                }
                default:
                    return {write_status_t::unreadable, src_offset};
            }
        }

        write_result_t write_column_slice(vector_t& dst,
                                          const ch::ColumnRef& raw_col,
                                          std::size_t src_offset,
                                          std::size_t dst_offset,
                                          std::size_t count) {
            using c = ch::Type;
            if (count == 0) {
                return {};
            }
            const auto unwrapped = unwrap_nullable(raw_col);
            if (unwrapped.failed) {
                return {write_status_t::unreadable, src_offset};
            }
            const auto& col = unwrapped.column;
            const auto* nulls = unwrapped.nulls;
            const auto code = col->Type()->GetCode();

            if (code == c::Void) {
                if (nulls == nullptr) {
                    return {write_status_t::unreadable, src_offset};
                }
                for (std::size_t r = 0; r < count; ++r) {
                    if (nulls->At(src_offset + r) == 0) {
                        return {write_status_t::unreadable, src_offset + r};
                    }
                    dst.set_null(dst_offset + r, true);
                }
                return {};
            }

            if (code == c::LowCardinality) {
                if (dst.type().type() != logical_type::TEXT && dst.type().type() != logical_type::STRING_LITERAL) {
                    return {write_status_t::fallback, src_offset};
                }
                auto* buf = ensure_string_buffer(dst);
                auto* out = dst.data<std::string_view>() + dst_offset;
                for (std::size_t r = 0; r < count; ++r) {
                    if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                        dst.set_null(dst_offset + r, true);
                        continue;
                    }
                    const auto item = col->GetItem(src_offset + r);
                    if (item.type == c::Void) {
                        dst.set_null(dst_offset + r, true);
                    } else if (item.type == c::String || item.type == c::FixedString) {
                        store_string(buf, out, r, std::string_view{item.data});
                    } else {
                        return {write_status_t::unreadable, src_offset + r};
                    }
                }
                return {};
            }

            switch (dst.type().type()) {
                case logical_type::BOOLEAN: {
                    if (code != c::UInt8) {
                        return {write_status_t::fallback, src_offset};
                    }
                    const auto src = col->As<ch::ColumnUInt8>();
                    auto* out = dst.data<bool>() + dst_offset;
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                        } else {
                            out[r] = src->At(src_offset + r) != 0;
                        }
                    }
                    return {};
                }
                case logical_type::TINYINT:
                    return write_integer_col<int8_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::SMALLINT:
                    return write_integer_col<int16_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::INTEGER:
                    return write_integer_col<int32_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::BIGINT:
                    return write_integer_col<int64_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::UTINYINT:
                    return write_integer_col<uint8_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::USMALLINT:
                    return write_integer_col<uint16_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::UINTEGER:
                    return write_integer_col<uint32_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::UBIGINT:
                    return write_integer_col<uint64_t>(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::FLOAT:
                    if (code != c::Float32) {
                        return {write_status_t::fallback, src_offset};
                    }
                    return write_numeric_col<float, float>(dst, *col->As<ch::ColumnFloat32>(), nulls, src_offset, dst_offset, count);
                case logical_type::DOUBLE:
                    if (code == c::Float32) {
                        return write_numeric_col<float, double>(dst, *col->As<ch::ColumnFloat32>(), nulls, src_offset, dst_offset, count);
                    }
                    if (code != c::Float64) {
                        return {write_status_t::fallback, src_offset};
                    }
                    return write_numeric_col<double, double>(dst, *col->As<ch::ColumnFloat64>(), nulls, src_offset, dst_offset, count);
                case logical_type::DECIMAL: {
                    if (code != c::Decimal && code != c::Decimal32 && code != c::Decimal64 && code != c::Decimal128) {
                        return {write_status_t::fallback, src_offset};
                    }
                    const auto src = col->As<ch::ColumnDecimal>();
                    const auto* spec = dst.type().extension_as<components::types::decimal_logical_type_extension>();
                    if (!src || spec == nullptr || src->GetScale() != spec->scale() ||
                        src->GetPrecision() > spec->width()) {
                        return {write_status_t::fallback, src_offset};
                    }
                    switch (dst.type().to_physical_type()) {
                        case physical_type::INT16:
                            write_decimal_phys<int16_t>(dst, *src, nulls, src_offset, dst_offset, count);
                            return {};
                        case physical_type::INT32:
                            write_decimal_phys<int32_t>(dst, *src, nulls, src_offset, dst_offset, count);
                            return {};
                        case physical_type::INT64:
                            write_decimal_phys<int64_t>(dst, *src, nulls, src_offset, dst_offset, count);
                            return {};
                        default:
                            write_decimal_phys<components::types::int128_t>(dst, *src, nulls, src_offset, dst_offset, count);
                            return {};
                    }
                }
                case logical_type::TEXT:
                case logical_type::STRING_LITERAL:
                    return write_text_col(dst, col, code, nulls, src_offset, dst_offset, count);
                case logical_type::UUID: {
                    if (code != c::UUID) {
                        return {write_status_t::fallback, src_offset};
                    }
                    const auto src = col->As<ch::ColumnUUID>();
                    auto* out = dst.data<components::types::uint128_t>() + dst_offset;
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                        } else {
                            out[r] = uuid_value(src->At(src_offset + r));
                        }
                    }
                    return {};
                }
                case logical_type::DATE: {
                    auto* out = dst.data<core::date::date_t>() + dst_offset;
                    if (code == c::Date) {
                        const auto src = col->As<ch::ColumnDate>();
                        for (std::size_t r = 0; r < count; ++r) {
                            if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                                dst.set_null(dst_offset + r, true);
                            } else {
                                out[r] = core::date::date_t{core::date::days{
                                    static_cast<int32_t>(static_cast<int64_t>(src->RawAt(src_offset + r)) - k_engine_epoch_day)}};
                            }
                        }
                        return {};
                    }
                    if (code == c::Date32) {
                        const auto src = col->As<ch::ColumnDate32>();
                        for (std::size_t r = 0; r < count; ++r) {
                            if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                                dst.set_null(dst_offset + r, true);
                            } else {
                                out[r] = core::date::date_t{core::date::days{
                                    static_cast<int32_t>(static_cast<int64_t>(src->RawAt(src_offset + r)) - k_engine_epoch_day)}};
                            }
                        }
                        return {};
                    }
                    return {write_status_t::fallback, src_offset};
                }
                case logical_type::TIMESTAMP_TZ: {
                    auto* out = dst.data<core::date::timestamptz_t>() + dst_offset;
                    if (code == c::DateTime) {
                        const auto src = col->As<ch::ColumnDateTime>();
                        for (std::size_t r = 0; r < count; ++r) {
                            if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                                dst.set_null(dst_offset + r, true);
                            } else {
                                const int64_t micros =
                                    (static_cast<int64_t>(src->RawAt(src_offset + r)) - k_engine_epoch_second) * 1'000'000;
                                out[r] = core::date::timestamptz_t{core::date::microseconds{micros}};
                            }
                        }
                        return {};
                    }
                    if (code == c::DateTime64) {
                        const auto src = col->As<ch::ColumnDateTime64>();
                        const auto scale = ticks_per_second(src->GetPrecision());
                        if (!scale.has_value()) {
                            return {write_status_t::unreadable, src_offset};
                        }
                        for (std::size_t r = 0; r < count; ++r) {
                            if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                                dst.set_null(dst_offset + r, true);
                                continue;
                            }
                            const int64_t ticks = src->At(src_offset + r);
                            int64_t seconds = ticks / *scale;
                            int64_t fraction = ticks % *scale;
                            if (fraction < 0) {
                                fraction += *scale;
                                --seconds;
                            }
                            const int64_t frac_micros =
                                *scale >= 1'000'000 ? fraction / (*scale / 1'000'000) : fraction * (1'000'000 / *scale);
                            const int64_t micros = (seconds - k_engine_epoch_second) * 1'000'000 + frac_micros;
                            out[r] = core::date::timestamptz_t{core::date::microseconds{micros}};
                        }
                        return {};
                    }
                    return {write_status_t::fallback, src_offset};
                }
                case logical_type::STRUCT: {
                    if (code != c::Tuple) {
                        return {write_status_t::fallback, src_offset};
                    }
                    const auto tuple_col = col->As<ch::ColumnTuple>();
                    auto& entries = dst.entries();
                    if (!tuple_col || tuple_col->TupleSize() != entries.size()) {
                        return {write_status_t::fallback, src_offset};
                    }
                    if (nulls != nullptr) {
                        for (std::size_t r = 0; r < count; ++r) {
                            if (nulls->At(src_offset + r) != 0) {
                                dst.set_null(dst_offset + r, true);
                            }
                        }
                    }
                    for (std::size_t f = 0; f < entries.size(); ++f) {
                        auto res = write_column_slice(*entries[f], (*tuple_col)[f], src_offset, dst_offset, count);
                        if (res.status != write_status_t::ok) {
                            return res;
                        }
                    }
                    return {};
                }
                case logical_type::LIST: {
                    if (code != c::Array) {
                        return {write_status_t::fallback, src_offset};
                    }
                    const auto array_col = col->As<ch::ColumnArray>();
                    if (!array_col) {
                        return {write_status_t::unreadable, src_offset};
                    }
                    auto* list_buf = static_cast<list_vector_buffer_t*>(dst.auxiliary().get());
                    if (list_buf == nullptr) {
                        return {write_status_t::unreadable, src_offset};
                    }
                    auto* entries = dst.data<components::types::list_entry_t>() + dst_offset;
                    for (std::size_t r = 0; r < count; ++r) {
                        if (nulls != nullptr && nulls->At(src_offset + r) != 0) {
                            dst.set_null(dst_offset + r, true);
                            entries[r] = components::types::list_entry_t{list_buf->size(), 0};
                            continue;
                        }
                        const auto items = array_col->GetAsColumn(src_offset + r);
                        if (!items) {
                            return {write_status_t::unreadable, src_offset + r};
                        }
                        const std::size_t len = items->Size();
                        const std::uint64_t elem_offset = list_buf->size();
                        list_buf->reserve(elem_offset + len);
                        auto res = write_column_slice(list_buf->nested_data(), items, 0, elem_offset, len);
                        if (res.status != write_status_t::ok) {
                            return {res.status, src_offset + r};
                        }
                        list_buf->set_size(elem_offset + len);
                        entries[r] = components::types::list_entry_t{elem_offset, len};
                    }
                    return {};
                }
                default:
                    return {write_status_t::fallback, src_offset};
            }
        }

        core::error_t unreadable_value(std::pmr::memory_resource* resource,
                                       const ch::Block& block,
                                       std::size_t col,
                                       std::size_t result_row,
                                       const declared_types_t& declared_types) {
            std::string msg = "wire type " + block[col]->Type()->GetName();
            if (const std::string* named = declared_string(declared_types, col)) {
                auto wire = wire_type(resource, block, col);
                auto declared = build_from_named_string(resource, *named, block.GetColumnName(col));
                if (represents(declared, wire)) {
                    msg += " declared " + *named;
                }
            }
            msg += " cannot be converted to the column's type";
            return converter_value_error(resource,
                                         "ClickHouse",
                                         block.GetColumnName(col),
                                         result_row,
                                         msg,
                                         core::error_code_t::datatype_mismatch);
        }

        core::error_t fill_page_column(std::pmr::memory_resource* resource,
                                       const components::casts::cast_registry_t& casts,
                                       std::string_view statement,
                                       data_chunk_t& page,
                                       std::size_t col,
                                       std::span<const block_span_t> spans,
                                       const declared_types_t& declared_remote_types,
                                       core::date::time_zone_t timezone,
                                       bool as_answered) {
            std::size_t dst_offset = 0;
            bool need_fallback = false;
            for (const auto& span : spans) {
                if (col >= span.block->GetColumnCount()) {
                    return make_error(resource,
                                      core::error_code_t::protocol_violation,
                                      "ClickHouse block of " + std::to_string(span.block->GetRowCount()) +
                                          " row(s) has no column " + std::to_string(col));
                }
                const auto res = write_column_slice(page.data[col],
                                                    (*span.block)[col],
                                                    span.offset,
                                                    dst_offset,
                                                    span.count);
                if (res.status == write_status_t::unreadable) {
                    const std::size_t result_row = span.result_offset + (res.bad_row - span.offset);
                    return unreadable_value(resource, *span.block, col, result_row, declared_remote_types);
                }
                if (res.status == write_status_t::fallback) {
                    if (as_answered) {
                        const std::size_t result_row = span.result_offset + (res.bad_row - span.offset);
                        return unreadable_value(resource, *span.block, col, result_row, declared_remote_types);
                    }
                    need_fallback = true;
                    break;
                }
                dst_offset += span.count;
            }
            if (!need_fallback) {
                return core::error_t::no_error();
            }

            // Convert this single page column to its wire/declared source type, then delegate to cast_registry_t.
            const auto source_type = column_type(resource, *spans.front().block, col, declared_remote_types);
            vector_t source(resource, source_type, std::max<std::uint64_t>(page.size(), 1));
            std::size_t src_dst_offset = 0;
            for (const auto& span : spans) {
                const auto res = write_column_slice(source,
                                                    (*span.block)[col],
                                                    span.offset,
                                                    src_dst_offset,
                                                    span.count);
                if (res.status != write_status_t::ok) {
                    const std::size_t result_row = span.result_offset + (res.bad_row - span.offset);
                    return unreadable_value(resource, *span.block, col, result_row, declared_remote_types);
                }
                src_dst_offset += span.count;
            }
            auto converted = cast_column_fallback(resource,
                                                  casts,
                                                  statement,
                                                  col,
                                                  page.data[col].type(),
                                                  timezone,
                                                  source,
                                                  page.size());
            if (converted.has_error()) {
                return converted.error();
            }
            page.data[col] = std::move(converted.value());
            return core::error_t::no_error();
        }

        core::error_t emit_blocks_as_pages(std::pmr::memory_resource* resource,
                                           const components::casts::cast_registry_t& casts,
                                           std::string_view statement,
                                           std::span<const ch::Block> blocks,
                                           std::size_t result_offset,
                                           std::span<const complex_logical_type> target_types,
                                           const std::vector<std::optional<std::string>>& declared_remote_types,
                                           core::date::time_zone_t timezone,
                                           bool as_answered,
                                           otterstax::function_ref_t<bool()> is_cancelled,
                                           otterstax::function_ref_t<bool(data_chunk_t)> emit) {
            const ch::Block* schema_block = nullptr;
            std::size_t total_rows = 0;
            for (const auto& b : blocks) {
                if (b.GetColumnCount() > 0 && schema_block == nullptr) {
                    schema_block = &b;
                }
                total_rows += b.GetRowCount();
            }
            if (schema_block == nullptr) {
                if (!as_answered && !target_types.empty()) {
                    return column_count_mismatch(resource, "ClickHouse", statement, 0, target_types.size());
                }
                return core::error_t::no_error();
            }
            const std::size_t ncols = schema_block->GetColumnCount();
            if (!as_answered && ncols != target_types.size()) {
                return column_count_mismatch(resource, "ClickHouse", statement, ncols, target_types.size());
            }
            if (total_rows == 0) {
                return core::error_t::no_error();
            }

            const auto page_types = build_page_types(
                resource,
                ncols,
                target_types,
                as_answered,
                [&](std::size_t c) { return column_type(resource, *schema_block, c, declared_remote_types); });

            std::size_t block_idx = 0;
            std::size_t row_in_block = 0;
            std::size_t emitted_rows = 0;
            std::array<block_span_t, 1> single_span{};
            std::vector<block_span_t> multi_spans;

            while (emitted_rows < total_rows) {
                if (is_cancelled()) {
                    return core::error_t::no_error();
                }
                const std::size_t page_rows =
                    std::min<std::size_t>(DEFAULT_VECTOR_CAPACITY, total_rows - emitted_rows);
                std::span<const block_span_t> spans;
                if (blocks.size() == 1) {
                    single_span[0] = block_span_t{&blocks[0], row_in_block, page_rows, result_offset + emitted_rows};
                    row_in_block += page_rows;
                    spans = single_span;
                } else {
                    multi_spans.clear();
                    std::size_t remaining = page_rows;
                    while (remaining > 0 && block_idx < blocks.size()) {
                        const auto& b = blocks[block_idx];
                        const std::size_t available = b.GetRowCount() - row_in_block;
                        if (available == 0) {
                            ++block_idx;
                            row_in_block = 0;
                            continue;
                        }
                        const std::size_t take = std::min(remaining, available);
                        multi_spans.push_back(block_span_t{&b,
                                                           row_in_block,
                                                           take,
                                                           result_offset + emitted_rows + (page_rows - remaining)});
                        row_in_block += take;
                        remaining -= take;
                        if (row_in_block == b.GetRowCount()) {
                            ++block_idx;
                            row_in_block = 0;
                        }
                    }
                    spans = multi_spans;
                }

                data_chunk_t page(resource, page_types, page_rows);
                page.set_cardinality(page_rows);
                for (std::size_t c = 0; c < ncols; ++c) {
                    if (auto err = fill_page_column(resource,
                                                    casts,
                                                    statement,
                                                    page,
                                                    c,
                                                    spans,
                                                    declared_remote_types,
                                                    timezone,
                                                    as_answered);
                        err.contains_error()) {
                        return err;
                    }
                }
                if (!emit(std::move(page))) {
                    return core::error_t::no_error();
                }
                emitted_rows += page_rows;
            }
            return core::error_t::no_error();
        }
    } // namespace

    core::result_wrapper_t<std::vector<data_chunk_t>>
    convert_blocks_to_pages(std::pmr::memory_resource* resource,
                            const components::casts::cast_registry_t& casts,
                            std::string_view statement,
                            const std::vector<ch::Block>& blocks,
                            std::span<const complex_logical_type> target_types,
                            const std::vector<std::optional<std::string>>& declared_remote_types,
                            core::date::time_zone_t timezone,
                            bool as_answered) {
        OTX_ZONE_N("clickhouse::convert_blocks_to_pages");
        std::size_t total_rows = 0;
        for (const auto& b : blocks) {
            total_rows += b.GetRowCount();
        }
        std::vector<data_chunk_t> pages;
        pages.reserve((total_rows + DEFAULT_VECTOR_CAPACITY - 1) / DEFAULT_VECTOR_CAPACITY);
        auto never_cancelled = []() noexcept { return false; };
        auto push_page = [&](data_chunk_t page) {
            pages.push_back(std::move(page));
            return true;
        };
        auto err = emit_blocks_as_pages(resource,
                                        casts,
                                        statement,
                                        blocks,
                                        0,
                                        target_types,
                                        declared_remote_types,
                                        timezone,
                                        as_answered,
                                        otterstax::function_ref_t<bool()>{never_cancelled},
                                        otterstax::function_ref_t<bool(data_chunk_t)>{push_page});
        if (err.contains_error()) {
            return std::move(err);
        }
        return pages;
    }

    core::error_t convert_block_to_pages(std::pmr::memory_resource* resource,
                                         const components::casts::cast_registry_t& casts,
                                         std::string_view statement,
                                         const ch::Block& block,
                                         std::size_t result_offset,
                                         std::span<const complex_logical_type> target_types,
                                         const std::vector<std::optional<std::string>>& declared_remote_types,
                                         core::date::time_zone_t timezone,
                                         bool as_answered,
                                         otterstax::function_ref_t<bool()> is_cancelled,
                                         otterstax::function_ref_t<bool(data_chunk_t)> emit) {
        OTX_ZONE_N("clickhouse::convert_block_to_pages");
        return emit_blocks_as_pages(resource,
                                    casts,
                                    statement,
                                    std::span<const ch::Block>{&block, 1},
                                    result_offset,
                                    target_types,
                                    declared_remote_types,
                                    timezone,
                                    as_answered,
                                    is_cancelled,
                                    emit);
    }

    complex_logical_type block_to_struct(std::pmr::memory_resource* resource,
                                         const ch::Block& block,
                                         const std::unordered_map<std::string, std::string>& named_type_overrides) {
        OTX_ZONE_N("clickhouse::block_to_struct");
        const std::size_t ncols = block.GetColumnCount();
        std::pmr::vector<complex_logical_type> fields(resource);
        fields.reserve(ncols);
        declared_types_t declared_types(ncols);
        for (std::size_t col = 0; col < ncols; ++col) {
            if (const auto it = named_type_overrides.find(block.GetColumnName(col)); it != named_type_overrides.end()) {
                declared_types[col] = it->second;
            }
        }
        for (std::size_t col = 0; col < ncols; ++col) {
            fields.emplace_back(column_type(resource, block, col, declared_types));
        }
        return complex_logical_type::create_struct("", std::move(fields));
    }
} // namespace otterstax::backends::clickhouse
