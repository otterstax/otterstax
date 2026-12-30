// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/postgresql/chunk_converter.hpp"

#include "backends/common/cast_fallback.hpp"
#include "backends/common/converter_utils.hpp"
#include "utility/tracy_profiler.hpp"

#include <components/casts/kernels/string_cast.hpp>
#include <components/types/uuid.hpp>
#include <components/vector/vector.hpp>
#include <components/vector/vector_buffer.hpp>
#include <core/date/date_parse.hpp>
#include <core/date/date_types.hpp>

#include <algorithm>
#include <charconv>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>

namespace otterstax::backends::postgresql {
    namespace {
        using components::casts::kernels::detail::parse_outcome;
        using components::types::complex_logical_type;
        using components::types::logical_type;
        using components::types::physical_type;
        using components::vector::data_chunk_t;
        using components::vector::DEFAULT_VECTOR_CAPACITY;
        using components::vector::vector_t;

        namespace pg_oid {
            constexpr Oid BOOLOID = 16;
            constexpr Oid BYTEAOID = 17;
            constexpr Oid CHAROID = 18;
            constexpr Oid INT8OID = 20;
            constexpr Oid INT2OID = 21;
            constexpr Oid INT4OID = 23;
            constexpr Oid TEXTOID = 25;
            constexpr Oid OIDOID = 26;
            constexpr Oid JSONOID = 114;
            constexpr Oid FLOAT4OID = 700;
            constexpr Oid FLOAT8OID = 701;
            constexpr Oid VARCHAROID = 1043;
            constexpr Oid DATEOID = 1082;
            constexpr Oid TIMEOID = 1083;
            constexpr Oid TIMESTAMPOID = 1114;
            constexpr Oid TIMESTAMPTZOID = 1184;
            constexpr Oid INTERVALOID = 1186;
            constexpr Oid TIMETZOID = 1266;
            constexpr Oid NUMERICOID = 1700;
            constexpr Oid UUIDOID = 2950;
            constexpr Oid JSONBOID = 3802;
        } // namespace pg_oid

        enum class write_status_t : std::uint8_t
        {
            ok,
            fallback,
            malformed,
            out_of_range
        };

        struct write_result_t {
            write_status_t status{write_status_t::ok};
            int bad_row{0};
        };

        template<typename T>
        concept pg_signed_int_c = std::same_as<T, int16_t> || std::same_as<T, int32_t> || std::same_as<T, int64_t>;

        template<typename T>
        concept pg_decimal_phys_c = std::same_as<T, int16_t> || std::same_as<T, int32_t> || std::same_as<T, int64_t> ||
                                    std::same_as<T, components::types::int128_t>;

        template<typename T>
        using temporal_parser_t = std::optional<T> (*)(std::string_view);

        std::string_view cell_text(PGresult* result, int row, int col) noexcept {
            const char* data = PQgetvalue(result, row, col);
            const int len = PQgetlength(result, row, col);
            return std::string_view{data, static_cast<std::size_t>(std::max(0, len))};
        }

        // PostgreSQL encodes NUMERIC(p, s) typmod as ((p << 16) | s) + VARHDRSZ with an 11-bit signed scale.
        std::optional<std::pair<long long, long long>> numeric_spec(int typmod) noexcept {
            constexpr int varhdrsz = 4;
            if (typmod < varhdrsz) {
                return std::nullopt;
            }
            const int modifier = typmod - varhdrsz;
            const long long precision = (modifier >> 16) & 0xffff;
            const long long scale = ((modifier & 0x7ff) ^ 1024) - 1024;
            return std::make_pair(precision, scale);
        }

        const pg_enum_descriptor* find_enum_descriptor(Oid pg_type, const pg_enum_oid_map& enum_oids) noexcept {
            const auto it = enum_oids.find(static_cast<unsigned int>(pg_type));
            return it == enum_oids.end() ? nullptr : &it->second;
        }

        complex_logical_type make_enum_type(const pg_enum_descriptor& desc, const std::string& alias) {
            std::vector<components::types::enum_entry_t> entries;
            entries.reserve(desc.values.size());
            int32_t counter = 0;
            for (const auto& label : desc.values) {
                entries.push_back(components::types::enum_entry_t{label, counter++});
            }
            return complex_logical_type::create_enum(desc.typname, std::move(entries), alias);
        }

        complex_logical_type wire_column_type(std::pmr::memory_resource* resource,
                                              PGresult* result,
                                              int col,
                                              const pg_enum_oid_map& enum_oids) {
            const char* column_name = PQfname(result, col);
            const Oid pg_type = PQftype(result, col);
            if (const auto* desc = find_enum_descriptor(pg_type, enum_oids)) {
                return make_enum_type(*desc, column_name);
            }
            switch (pg_type) {
                case pg_oid::BOOLOID:
                    return {logical_type::BOOLEAN, column_name};
                case pg_oid::INT2OID:
                    return {logical_type::SMALLINT, column_name};
                case pg_oid::INT4OID:
                case pg_oid::OIDOID:
                    return {logical_type::INTEGER, column_name};
                case pg_oid::INT8OID:
                    return {logical_type::BIGINT, column_name};
                case pg_oid::FLOAT4OID:
                    return {logical_type::FLOAT, column_name};
                case pg_oid::FLOAT8OID:
                    return {logical_type::DOUBLE, column_name};
                case pg_oid::NUMERICOID:
                    if (const auto spec = numeric_spec(PQfmod(result, col))) {
                        if (auto decimal = make_decimal_type(resource, spec->first, spec->second, column_name)) {
                            return std::move(*decimal);
                        }
                    }
                    return {logical_type::TEXT, column_name};
                case pg_oid::DATEOID:
                    return {logical_type::DATE, column_name};
                case pg_oid::TIMEOID:
                    return {logical_type::TIME, column_name};
                case pg_oid::TIMETZOID:
                    return {logical_type::TIME_TZ, column_name};
                case pg_oid::TIMESTAMPOID:
                    return {logical_type::TIMESTAMP, column_name};
                case pg_oid::TIMESTAMPTZOID:
                    return {logical_type::TIMESTAMP_TZ, column_name};
                case pg_oid::INTERVALOID:
                    return {logical_type::INTERVAL, column_name};
                case pg_oid::UUIDOID:
                    return {logical_type::UUID, column_name};
                case pg_oid::BYTEAOID:
                case pg_oid::CHAROID:
                case pg_oid::TEXTOID:
                case pg_oid::VARCHAROID:
                case pg_oid::JSONOID:
                case pg_oid::JSONBOID:
                default:
                    return {logical_type::TEXT, column_name};
            }
        }

        template<pg_signed_int_c Target>
        write_result_t
        write_int_col(vector_t& dst, PGresult* result, int col, int start_row, std::size_t dst_row, std::size_t count) {
            auto* out = dst.data<Target>();
            for (std::size_t r = 0; r < count; ++r) {
                const int src_row = start_row + static_cast<int>(r);
                const std::size_t target_row = dst_row + r;
                if (PQgetisnull(result, src_row, col)) {
                    dst.set_null(target_row, true);
                    continue;
                }
                const auto text = cell_text(result, src_row, col);
                const char* const cell_end = text.data() + text.size();
                Target value = 0;
                const auto [ptr, ec] = std::from_chars(text.data(), cell_end, value);
                if (ec == std::errc::result_out_of_range) {
                    return {write_status_t::out_of_range, src_row};
                }
                if (ec != std::errc{} || ptr != cell_end) {
                    return {write_status_t::malformed, src_row};
                }
                out[target_row] = value;
            }
            return {};
        }

        template<std::floating_point Target>
        write_result_t write_float_col(vector_t& dst,
                                       PGresult* result,
                                       int col,
                                       int start_row,
                                       std::size_t dst_row,
                                       std::size_t count) {
            auto* out = dst.data<Target>();
            for (std::size_t r = 0; r < count; ++r) {
                const int src_row = start_row + static_cast<int>(r);
                const std::size_t target_row = dst_row + r;
                if (PQgetisnull(result, src_row, col)) {
                    dst.set_null(target_row, true);
                    continue;
                }
                const auto text = cell_text(result, src_row, col);
                const char* const cell_end = text.data() + text.size();
                Target value{};
                const auto [ptr, ec] = std::from_chars(text.data(), cell_end, value);
                if (ec == std::errc::result_out_of_range) {
                    return {write_status_t::out_of_range, src_row};
                }
                if (ec != std::errc{} || ptr != cell_end) {
                    return {write_status_t::malformed, src_row};
                }
                out[target_row] = value;
            }
            return {};
        }

        template<typename T, temporal_parser_t<T> Parse>
        write_result_t write_temporal_col(vector_t& dst,
                                          PGresult* result,
                                          int col,
                                          int start_row,
                                          std::size_t dst_row,
                                          std::size_t count) {
            for (std::size_t r = 0; r < count; ++r) {
                const int src_row = start_row + static_cast<int>(r);
                const std::size_t target_row = dst_row + r;
                if (PQgetisnull(result, src_row, col)) {
                    dst.set_null(target_row, true);
                    continue;
                }
                const auto text = cell_text(result, src_row, col);
                auto value = Parse(text);
                if (!value) {
                    return {text.find("infinity") != std::string_view::npos ? write_status_t::out_of_range
                                                                            : write_status_t::malformed,
                            src_row};
                }
                dst.set_value(target_row, *value);
            }
            return {};
        }

        write_result_t
        write_uuid_col(vector_t& dst, PGresult* result, int col, int start_row, std::size_t dst_row, std::size_t count) {
            auto* out = dst.data<components::types::uint128_t>();
            for (std::size_t r = 0; r < count; ++r) {
                const int src_row = start_row + static_cast<int>(r);
                const std::size_t target_row = dst_row + r;
                if (PQgetisnull(result, src_row, col)) {
                    dst.set_null(target_row, true);
                    continue;
                }
                if (!components::types::parse_uuid(cell_text(result, src_row, col), &out[target_row])) {
                    return {write_status_t::malformed, src_row};
                }
            }
            return {};
        }

        write_result_t write_interval_col(vector_t& dst,
                                          PGresult* result,
                                          int col,
                                          int start_row,
                                          std::size_t dst_row,
                                          std::size_t count) {
            for (std::size_t r = 0; r < count; ++r) {
                const int src_row = start_row + static_cast<int>(r);
                const std::size_t target_row = dst_row + r;
                if (PQgetisnull(result, src_row, col)) {
                    dst.set_null(target_row, true);
                    continue;
                }
                const auto text = cell_text(result, src_row, col);
                auto value = core::date::parse_interval(dst.resource(), text);
                if (value.has_error()) {
                    const bool range = value.error().type == core::error_code_t::numeric_value_out_of_range ||
                                       text.find("infinity") != std::string_view::npos;
                    return {range ? write_status_t::out_of_range : write_status_t::malformed, src_row};
                }
                dst.set_value(target_row, std::move(value.value()));
            }
            return {};
        }

        template<pg_decimal_phys_c PhysT>
        write_result_t write_decimal_col(vector_t& dst,
                                         const components::types::decimal_logical_type_extension& spec,
                                         PGresult* result,
                                         int col,
                                         int start_row,
                                         std::size_t dst_row,
                                         std::size_t count) {
            auto* out = dst.data<PhysT>();
            const auto nan_value = components::types::decimal_special::not_a_number(spec.stored_as());
            for (std::size_t r = 0; r < count; ++r) {
                const int src_row = start_row + static_cast<int>(r);
                const std::size_t target_row = dst_row + r;
                if (PQgetisnull(result, src_row, col)) {
                    dst.set_null(target_row, true);
                    continue;
                }
                const auto text = cell_text(result, src_row, col);
                if (text == "NaN") {
                    out[target_row] = static_cast<PhysT>(nan_value);
                    continue;
                }
                components::types::int128_t unscaled = 0;
                const auto outcome =
                    components::casts::kernels::detail::parse_decimal(text, spec.width(), spec.scale(), &unscaled);
                if (outcome != parse_outcome::parsed) {
                    return {outcome == parse_outcome::out_of_range ? write_status_t::out_of_range
                                                                   : write_status_t::malformed,
                            src_row};
                }
                out[target_row] = static_cast<PhysT>(unscaled);
            }
            return {};
        }

        bool is_text_like_oid(Oid pg_type, const pg_enum_oid_map& enum_oids) noexcept {
            if (find_enum_descriptor(pg_type, enum_oids) != nullptr) {
                return false;
            }
            switch (pg_type) {
                case pg_oid::BOOLOID:
                case pg_oid::BYTEAOID:
                case pg_oid::INT2OID:
                case pg_oid::INT4OID:
                case pg_oid::INT8OID:
                case pg_oid::OIDOID:
                case pg_oid::FLOAT4OID:
                case pg_oid::FLOAT8OID:
                case pg_oid::DATEOID:
                case pg_oid::TIMEOID:
                case pg_oid::TIMETZOID:
                case pg_oid::TIMESTAMPOID:
                case pg_oid::TIMESTAMPTZOID:
                case pg_oid::INTERVALOID:
                    return false;
                default:
                    return true;
            }
        }

        std::optional<int32_t> enum_ordinal_of(const components::types::enum_logical_type_extension& extension,
                                               std::string_view key) noexcept {
            const auto& entries = extension.entries();
            const auto it = std::find_if(entries.begin(), entries.end(), [key](const auto& entry) {
                return entry.label == key;
            });
            if (it == entries.end()) {
                return std::nullopt;
            }
            return it->value;
        }

        write_result_t write_text_col(vector_t& dst,
                                      PGresult* result,
                                      int col,
                                      Oid pg_type,
                                      const pg_enum_oid_map& enum_oids,
                                      int start_row,
                                      std::size_t dst_row,
                                      std::size_t count) {
            if (const auto* desc = find_enum_descriptor(pg_type, enum_oids)) {
                auto* buf = ensure_string_buffer(dst);
                auto* out = dst.data<std::string_view>();
                for (std::size_t r = 0; r < count; ++r) {
                    const int src_row = start_row + static_cast<int>(r);
                    const std::size_t target_row = dst_row + r;
                    if (PQgetisnull(result, src_row, col)) {
                        dst.set_null(target_row, true);
                        continue;
                    }
                    const auto label = cell_text(result, src_row, col);
                    if (std::find(desc->values.begin(), desc->values.end(), label) == desc->values.end()) {
                        return {write_status_t::malformed, src_row};
                    }
                    store_string(buf, out, target_row, label);
                }
                return {};
            }
            if (pg_type == pg_oid::BYTEAOID) {
                auto* buf = ensure_string_buffer(dst);
                auto* out = dst.data<std::string_view>();
                for (std::size_t r = 0; r < count; ++r) {
                    const int src_row = start_row + static_cast<int>(r);
                    const std::size_t target_row = dst_row + r;
                    if (PQgetisnull(result, src_row, col)) {
                        dst.set_null(target_row, true);
                        continue;
                    }
                    std::size_t len = 0;
                    unsigned char* unescaped =
                        PQunescapeBytea(reinterpret_cast<const unsigned char*>(PQgetvalue(result, src_row, col)), &len);
                    if (unescaped != nullptr) {
                        store_string(buf, out, target_row, std::string_view{reinterpret_cast<const char*>(unescaped), len});
                        PQfreemem(unescaped);
                    } else {
                        dst.set_null(target_row, true);
                    }
                }
                return {};
            }
            if (!is_text_like_oid(pg_type, enum_oids)) {
                return {write_status_t::fallback, start_row};
            }
            auto* buf = ensure_string_buffer(dst);
            auto* out = dst.data<std::string_view>();
            for (std::size_t r = 0; r < count; ++r) {
                const int src_row = start_row + static_cast<int>(r);
                const std::size_t target_row = dst_row + r;
                if (PQgetisnull(result, src_row, col)) {
                    dst.set_null(target_row, true);
                } else {
                    store_string(buf, out, target_row, cell_text(result, src_row, col));
                }
            }
            return {};
        }

        bool can_write_direct(const complex_logical_type& target,
                              Oid pg_type,
                              int typmod,
                              const pg_enum_oid_map& enum_oids) noexcept {
            switch (target.type()) {
                case logical_type::BOOLEAN:
                    return pg_type == pg_oid::BOOLOID;
                case logical_type::SMALLINT:
                    return pg_type == pg_oid::INT2OID;
                case logical_type::INTEGER:
                    return pg_type == pg_oid::INT2OID || pg_type == pg_oid::INT4OID || pg_type == pg_oid::OIDOID;
                case logical_type::BIGINT:
                    return pg_type == pg_oid::INT2OID || pg_type == pg_oid::INT4OID || pg_type == pg_oid::OIDOID ||
                           pg_type == pg_oid::INT8OID;
                case logical_type::FLOAT:
                    return pg_type == pg_oid::FLOAT4OID;
                case logical_type::DOUBLE:
                    return pg_type == pg_oid::FLOAT4OID || pg_type == pg_oid::FLOAT8OID;
                case logical_type::DECIMAL: {
                    if (pg_type != pg_oid::NUMERICOID) {
                        return false;
                    }
                    const auto* spec = target.extension_as<components::types::decimal_logical_type_extension>();
                    const auto wire = numeric_spec(typmod);
                    return spec != nullptr && wire.has_value() && wire->second == spec->scale() && wire->first >= 1 &&
                           wire->first <= spec->width();
                }
                case logical_type::TEXT:
                case logical_type::STRING_LITERAL:
                    return find_enum_descriptor(pg_type, enum_oids) != nullptr || pg_type == pg_oid::BYTEAOID ||
                           is_text_like_oid(pg_type, enum_oids);
                case logical_type::DATE:
                    return pg_type == pg_oid::DATEOID;
                case logical_type::TIME:
                    return pg_type == pg_oid::TIMEOID;
                case logical_type::TIME_TZ:
                    return pg_type == pg_oid::TIMETZOID;
                case logical_type::TIMESTAMP:
                    return pg_type == pg_oid::TIMESTAMPOID;
                case logical_type::TIMESTAMP_TZ:
                    return pg_type == pg_oid::TIMESTAMPTZOID;
                case logical_type::INTERVAL:
                    return pg_type == pg_oid::INTERVALOID;
                case logical_type::UUID:
                    return pg_type == pg_oid::UUIDOID;
                case logical_type::ENUM:
                    return find_enum_descriptor(pg_type, enum_oids) != nullptr && target.extension() != nullptr;
                default:
                    return false;
            }
        }

        write_result_t write_column_slice(vector_t& dst,
                                          PGresult* result,
                                          int col,
                                          Oid pg_type,
                                          int typmod,
                                          const pg_enum_oid_map& enum_oids,
                                          int start_row,
                                          std::size_t dst_row,
                                          std::size_t count) {
            if (count == 0) {
                return {};
            }
            const bool is_enum_oid = find_enum_descriptor(pg_type, enum_oids) != nullptr;
            switch (dst.type().type()) {
                case logical_type::BOOLEAN: {
                    if (pg_type != pg_oid::BOOLOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    auto* out = dst.data<bool>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const int src_row = start_row + static_cast<int>(r);
                        const std::size_t target_row = dst_row + r;
                        if (PQgetisnull(result, src_row, col)) {
                            dst.set_null(target_row, true);
                        } else {
                            const char* val = PQgetvalue(result, src_row, col);
                            out[target_row] = (val[0] == 't' || val[0] == 'T' || val[0] == '1');
                        }
                    }
                    return {};
                }
                case logical_type::SMALLINT:
                    if (pg_type != pg_oid::INT2OID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_int_col<int16_t>(dst, result, col, start_row, dst_row, count);
                case logical_type::INTEGER:
                    if (pg_type != pg_oid::INT2OID && pg_type != pg_oid::INT4OID && pg_type != pg_oid::OIDOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_int_col<int32_t>(dst, result, col, start_row, dst_row, count);
                case logical_type::BIGINT:
                    if (pg_type != pg_oid::INT2OID && pg_type != pg_oid::INT4OID && pg_type != pg_oid::OIDOID &&
                        pg_type != pg_oid::INT8OID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_int_col<int64_t>(dst, result, col, start_row, dst_row, count);
                case logical_type::FLOAT:
                    if (pg_type != pg_oid::FLOAT4OID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_float_col<float>(dst, result, col, start_row, dst_row, count);
                case logical_type::DOUBLE:
                    if (pg_type != pg_oid::FLOAT4OID && pg_type != pg_oid::FLOAT8OID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_float_col<double>(dst, result, col, start_row, dst_row, count);
                case logical_type::DECIMAL: {
                    if (pg_type != pg_oid::NUMERICOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    const auto* spec = dst.type().extension_as<components::types::decimal_logical_type_extension>();
                    const auto wire = numeric_spec(typmod);
                    if (spec == nullptr || !wire.has_value() || wire->second != spec->scale() || wire->first < 1 ||
                        wire->first > spec->width()) {
                        return {write_status_t::fallback, start_row};
                    }
                    switch (dst.type().to_physical_type()) {
                        case physical_type::INT16:
                            return write_decimal_col<int16_t>(dst, *spec, result, col, start_row, dst_row, count);
                        case physical_type::INT32:
                            return write_decimal_col<int32_t>(dst, *spec, result, col, start_row, dst_row, count);
                        case physical_type::INT64:
                            return write_decimal_col<int64_t>(dst, *spec, result, col, start_row, dst_row, count);
                        default:
                            return write_decimal_col<components::types::int128_t>(dst,
                                                                                  *spec,
                                                                                  result,
                                                                                  col,
                                                                                  start_row,
                                                                                  dst_row,
                                                                                  count);
                    }
                }
                case logical_type::TEXT:
                case logical_type::STRING_LITERAL:
                    return write_text_col(dst, result, col, pg_type, enum_oids, start_row, dst_row, count);
                case logical_type::DATE:
                    if (pg_type != pg_oid::DATEOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_temporal_col<core::date::date_t, &core::date::parse_date>(dst,
                                                                                           result,
                                                                                           col,
                                                                                           start_row,
                                                                                           dst_row,
                                                                                           count);
                case logical_type::TIME:
                    if (pg_type != pg_oid::TIMEOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_temporal_col<core::date::time_t, &core::date::parse_time>(dst,
                                                                                           result,
                                                                                           col,
                                                                                           start_row,
                                                                                           dst_row,
                                                                                           count);
                case logical_type::TIME_TZ:
                    if (pg_type != pg_oid::TIMETZOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_temporal_col<core::date::timetz_t, &core::date::parse_timetz>(dst,
                                                                                               result,
                                                                                               col,
                                                                                               start_row,
                                                                                               dst_row,
                                                                                               count);
                case logical_type::TIMESTAMP:
                    if (pg_type != pg_oid::TIMESTAMPOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_temporal_col<core::date::timestamp_t, &core::date::parse_timestamp>(dst,
                                                                                                     result,
                                                                                                     col,
                                                                                                     start_row,
                                                                                                     dst_row,
                                                                                                     count);
                case logical_type::TIMESTAMP_TZ:
                    if (pg_type != pg_oid::TIMESTAMPTZOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_temporal_col<core::date::timestamptz_t, &core::date::parse_timestamptz>(dst,
                                                                                                         result,
                                                                                                         col,
                                                                                                         start_row,
                                                                                                         dst_row,
                                                                                                         count);
                case logical_type::INTERVAL:
                    if (pg_type != pg_oid::INTERVALOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_interval_col(dst, result, col, start_row, dst_row, count);
                case logical_type::UUID:
                    if (pg_type != pg_oid::UUIDOID) {
                        return {write_status_t::fallback, start_row};
                    }
                    return write_uuid_col(dst, result, col, start_row, dst_row, count);
                case logical_type::ENUM: {
                    if (!is_enum_oid) {
                        return {write_status_t::fallback, start_row};
                    }
                    const auto* ext =
                        static_cast<const components::types::enum_logical_type_extension*>(dst.type().extension());
                    if (ext == nullptr) {
                        return {write_status_t::fallback, start_row};
                    }
                    auto* out = dst.data<int32_t>();
                    for (std::size_t r = 0; r < count; ++r) {
                        const int src_row = start_row + static_cast<int>(r);
                        const std::size_t target_row = dst_row + r;
                        if (PQgetisnull(result, src_row, col)) {
                            dst.set_null(target_row, true);
                            continue;
                        }
                        const auto ordinal = enum_ordinal_of(*ext, cell_text(result, src_row, col));
                        if (!ordinal) {
                            return {write_status_t::malformed, src_row};
                        }
                        out[target_row] = *ordinal;
                    }
                    return {};
                }
                default:
                    return {write_status_t::fallback, start_row};
            }
        }

        core::error_t value_error(std::pmr::memory_resource* resource,
                                  PGresult* result,
                                  int row,
                                  int col,
                                  write_status_t status,
                                  const pg_enum_oid_map& enum_oids,
                                  std::optional<std::size_t> display_row = std::nullopt) {
            const auto text = cell_text(result, row, col);
            std::string msg{"the value '"};
            msg.append(text.data(), text.size());
            msg.append(status == write_status_t::out_of_range ? "' is out of the column's range"
                                                              : "' has no reading as the column's type");
            if (const auto* desc = find_enum_descriptor(PQftype(result, col), enum_oids)) {
                msg.append(": a label of the PostgreSQL enum ");
                msg.append(desc->typname);
                msg.append(" added since its registration; the next startup registers it");
            }
            return converter_value_error(resource,
                                         "pg_to_chunk",
                                         PQfname(result, col),
                                         display_row.value_or(static_cast<std::size_t>(row)),
                                         msg,
                                         status == write_status_t::out_of_range
                                             ? core::error_code_t::numeric_value_out_of_range
                                             : core::error_code_t::invalid_text_representation);
        }

        core::error_t fill_page_column(std::pmr::memory_resource* resource,
                                       const components::casts::cast_registry_t& casts,
                                       std::string_view statement,
                                       data_chunk_t& page,
                                       PGresult* result,
                                       int col,
                                       const pg_enum_oid_map& enum_oids,
                                       int start_row,
                                       std::size_t page_rows,
                                       core::date::time_zone_t timezone,
                                       bool as_answered) {
            const Oid pg_type = PQftype(result, col);
            const int typmod = PQfmod(result, col);
            const auto res = write_column_slice(page.data[static_cast<std::size_t>(col)],
                                                result,
                                                col,
                                                pg_type,
                                                typmod,
                                                enum_oids,
                                                start_row,
                                                0,
                                                page_rows);
            if (res.status == write_status_t::ok) {
                return core::error_t::no_error();
            }
            if (res.status == write_status_t::malformed || res.status == write_status_t::out_of_range) {
                return value_error(resource, result, res.bad_row, col, res.status, enum_oids);
            }
            if (as_answered) {
                return value_error(resource, result, res.bad_row, col, write_status_t::malformed, enum_oids);
            }

            // Convert this single page column to its wire type, then delegate to cast_registry_t.
            const auto source_type = wire_column_type(resource, result, col, enum_oids);
            vector_t source(resource, source_type, std::max<std::uint64_t>(page_rows, 1));
            const auto src_res =
                write_column_slice(source, result, col, pg_type, typmod, enum_oids, start_row, 0, page_rows);
            if (src_res.status != write_status_t::ok) {
                return value_error(resource,
                                   result,
                                   src_res.bad_row,
                                   col,
                                   src_res.status == write_status_t::out_of_range ? write_status_t::out_of_range
                                                                                  : write_status_t::malformed,
                                   enum_oids);
            }
            auto converted = cast_column_fallback(resource,
                                                  casts,
                                                  statement,
                                                  static_cast<std::size_t>(col),
                                                  page.data[static_cast<std::size_t>(col)].type(),
                                                  timezone,
                                                  source,
                                                  page_rows);
            if (converted.has_error()) {
                return converted.error();
            }
            page.data[static_cast<std::size_t>(col)] = std::move(converted.value());
            return core::error_t::no_error();
        }
    } // namespace

    core::result_wrapper_t<std::vector<data_chunk_t>>
    convert_result_to_pages(std::pmr::memory_resource* resource,
                            const components::casts::cast_registry_t& casts,
                            std::string_view statement,
                            PGresult* result,
                            const pg_enum_oid_map& enum_oids,
                            std::span<const complex_logical_type> target_types,
                            core::date::time_zone_t timezone,
                            bool as_answered) {
        OTX_ZONE_N("postgresql::convert_result_to_pages");
        const int ncolumns = result == nullptr ? 0 : PQnfields(result);
        const std::size_t total_rows = result == nullptr ? 0 : static_cast<std::size_t>(std::max(0, PQntuples(result)));
        if (!as_answered && static_cast<std::size_t>(ncolumns) != target_types.size()) {
            return column_count_mismatch(resource,
                                         "PostgreSQL",
                                         statement,
                                         static_cast<std::size_t>(ncolumns),
                                         target_types.size());
        }
        if (total_rows == 0 || ncolumns == 0) {
            return std::vector<data_chunk_t>{};
        }

        const auto page_types = build_page_types(
            resource,
            static_cast<std::size_t>(ncolumns),
            target_types,
            as_answered,
            [&](std::size_t c) { return wire_column_type(resource, result, static_cast<int>(c), enum_oids); });

        std::vector<data_chunk_t> pages;
        pages.reserve((total_rows + DEFAULT_VECTOR_CAPACITY - 1) / DEFAULT_VECTOR_CAPACITY);

        for (std::size_t row = 0; row < total_rows;) {
            const std::size_t page_rows = std::min<std::size_t>(DEFAULT_VECTOR_CAPACITY, total_rows - row);
            data_chunk_t page(resource, page_types, page_rows);
            page.set_cardinality(page_rows);
            for (int c = 0; c < ncolumns; ++c) {
                if (auto err = fill_page_column(resource,
                                                casts,
                                                statement,
                                                page,
                                                result,
                                                c,
                                                enum_oids,
                                                static_cast<int>(row),
                                                page_rows,
                                                timezone,
                                                as_answered);
                    err.contains_error()) {
                    return std::move(err);
                }
            }
            pages.push_back(std::move(page));
            row += page_rows;
        }
        return pages;
    }

    complex_logical_type
    result_to_struct(std::pmr::memory_resource* resource, PGresult* result, const pg_enum_oid_map& enum_oids) {
        OTX_ZONE_N("postgresql::result_to_struct");
        const int ncolumns = result == nullptr ? 0 : PQnfields(result);
        std::pmr::vector<complex_logical_type> fields(resource);
        fields.reserve(static_cast<std::size_t>(ncolumns));
        for (int col = 0; col < ncolumns; ++col) {
            fields.emplace_back(wire_column_type(resource, result, col, enum_oids));
        }
        return complex_logical_type::create_struct("", std::move(fields));
    }

    pg_stream_accumulator_t::pg_stream_accumulator_t(std::pmr::memory_resource* resource,
                                                     const components::casts::cast_registry_t& casts,
                                                     std::string_view statement,
                                                     const pg_enum_oid_map& enum_oids,
                                                     std::span<const complex_logical_type> target_types,
                                                     core::date::time_zone_t timezone,
                                                     bool as_answered)
        : resource_(resource)
        , casts_(&casts)
        , statement_(statement)
        , enum_oids_(&enum_oids)
        , target_types_(target_types)
        , timezone_(timezone)
        , as_answered_(as_answered)
        , page_types_(resource) {}

    bool pg_stream_accumulator_t::page_full() const noexcept { return row_count_ == DEFAULT_VECTOR_CAPACITY; }

    core::error_t pg_stream_accumulator_t::init(PGresult* first_result) {
        const int ncolumns = first_result == nullptr ? 0 : PQnfields(first_result);
        if (!as_answered_ && static_cast<std::size_t>(ncolumns) != target_types_.size()) {
            return column_count_mismatch(resource_,
                                         "PostgreSQL",
                                         statement_,
                                         static_cast<std::size_t>(ncolumns),
                                         target_types_.size());
        }
        page_types_.clear();
        page_types_.reserve(static_cast<std::size_t>(ncolumns));
        columns_.clear();
        columns_.reserve(static_cast<std::size_t>(ncolumns));
        for (int c = 0; c < ncolumns; ++c) {
            const Oid pg_type = PQftype(first_result, c);
            const int typmod = PQfmod(first_result, c);
            complex_logical_type page_type = as_answered_
                                                 ? wire_column_type(resource_, first_result, c, *enum_oids_)
                                                 : target_types_[static_cast<std::size_t>(c)];
            const bool fallback = !as_answered_ && !can_write_direct(page_type, pg_type, typmod, *enum_oids_);
            complex_logical_type source_type =
                fallback ? wire_column_type(resource_, first_result, c, *enum_oids_)
                         : complex_logical_type{logical_type::NA};
            page_types_.emplace_back(std::move(page_type));
            columns_.push_back(column_plan_t{pg_type, typmod, fallback, std::move(source_type), std::nullopt});
        }
        initialized_ = true;
        return core::error_t::no_error();
    }

    core::error_t pg_stream_accumulator_t::append_row(PGresult* row_result) {
        if (columns_.empty()) {
            return core::error_t::no_error();
        }
        if (!page_.has_value()) {
            page_.emplace(resource_, page_types_, DEFAULT_VECTOR_CAPACITY);
            for (auto& col : columns_) {
                if (col.use_fallback) {
                    col.source_buf.emplace(resource_, col.source_type, DEFAULT_VECTOR_CAPACITY);
                }
            }
        }
        for (std::size_t c = 0; c < columns_.size(); ++c) {
            auto& col = columns_[c];
            vector_t& dst = col.use_fallback ? *col.source_buf : page_->data[c];
            const auto res = write_column_slice(dst,
                                                row_result,
                                                static_cast<int>(c),
                                                col.pg_type,
                                                col.typmod,
                                                *enum_oids_,
                                                0,
                                                row_count_,
                                                1);
            if (res.status != write_status_t::ok) {
                return value_error(resource_,
                                   row_result,
                                   0,
                                   static_cast<int>(c),
                                   res.status == write_status_t::out_of_range ? write_status_t::out_of_range
                                                                              : write_status_t::malformed,
                                   *enum_oids_,
                                   global_row_index_);
            }
        }
        ++row_count_;
        ++global_row_index_;
        return core::error_t::no_error();
    }

    core::result_wrapper_t<data_chunk_t> pg_stream_accumulator_t::take_page() {
        page_->set_cardinality(row_count_);
        for (std::size_t c = 0; c < columns_.size(); ++c) {
            if (!columns_[c].use_fallback) {
                continue;
            }
            auto converted = cast_column_fallback(resource_,
                                                  *casts_,
                                                  statement_,
                                                  c,
                                                  page_->data[c].type(),
                                                  timezone_,
                                                  *columns_[c].source_buf,
                                                  row_count_);
            columns_[c].source_buf.reset();
            if (converted.has_error()) {
                page_.reset();
                row_count_ = 0;
                return converted.error();
            }
            page_->data[c] = std::move(converted.value());
        }
        auto out = std::move(*page_);
        page_.reset();
        row_count_ = 0;
        return out;
    }
} // namespace otterstax::backends::postgresql
