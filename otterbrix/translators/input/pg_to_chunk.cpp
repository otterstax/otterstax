// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "pg_to_chunk.hpp"
#include "decimal_text.hpp"
#include "otterbrix/translators/error.hpp"

#include "utility/tracy_profiler.hpp"

#include <components/casts/kernels/string_cast.hpp>
#include <core/date/date_parse.hpp>
#include <core/pmr.hpp>

#include <algorithm>
#include <charconv>
#include <cstring>
#include <optional>
#include <string>
#include <utility>
#include <string_view>

// PostgreSQL OID constants (from pg_type.h)
namespace pg_oid {
    constexpr Oid BOOLOID = 16;
    constexpr Oid BYTEAOID = 17;
    constexpr Oid CHAROID = 18;
    constexpr Oid INT8OID = 20;
    constexpr Oid INT2OID = 21;
    constexpr Oid INT4OID = 23;
    constexpr Oid TEXTOID = 25;
    constexpr Oid OIDOID = 26;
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
    constexpr Oid JSONOID = 114;
    constexpr Oid JSONBOID = 3802;
} // namespace pg_oid

namespace tsl {

    // Internal linkage: the input translators reuse helper names (value_translator_t,
    // set_string, to_local_translator, ...); with external linkage the linker keeps one
    // definition of each for every translator, whatever its layout.
    namespace {
        using components::casts::kernels::detail::parse_outcome;

        // The column's own type travels with every call so an ENUM cell can be built
        // without a per-column closure.
        // Not parsed: the value has no reading as its column's type (malformed) or is past its range.
        using rows_to_otterbrix = parse_outcome (*)(data_chunk_t&, PGresult*, int, int, const types::complex_logical_type&);

        parse_outcome set_bool(data_chunk_t& chunk,
                      PGresult* result,
                      int row_index,
                      int column_index,
                      const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const char* val = PQgetvalue(result, row_index, column_index);
            bool bval = (val[0] == 't' || val[0] == 'T' || val[0] == '1');
            chunk.set_value(column_index, row_index, bval);
            return parse_outcome::parsed;
        }

        parse_outcome set_int16(data_chunk_t& chunk,
                       PGresult* result,
                       int row_index,
                       int column_index,
                       const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const char* val = PQgetvalue(result, row_index, column_index);
            int16_t value = 0;
            auto [ptr, ec] = std::from_chars(val, val + std::strlen(val), value);
            if (ec != std::errc{}) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            chunk.set_value(column_index, row_index, value);
            return parse_outcome::parsed;
        }

        parse_outcome set_int32(data_chunk_t& chunk,
                       PGresult* result,
                       int row_index,
                       int column_index,
                       const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const char* val = PQgetvalue(result, row_index, column_index);
            int32_t value = 0;
            auto [ptr, ec] = std::from_chars(val, val + std::strlen(val), value);
            if (ec != std::errc{}) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            chunk.set_value(column_index, row_index, value);
            return parse_outcome::parsed;
        }

        parse_outcome set_int64(data_chunk_t& chunk,
                       PGresult* result,
                       int row_index,
                       int column_index,
                       const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const char* val = PQgetvalue(result, row_index, column_index);
            int64_t value = 0;
            auto [ptr, ec] = std::from_chars(val, val + std::strlen(val), value);
            if (ec != std::errc{}) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            chunk.set_value(column_index, row_index, value);
            return parse_outcome::parsed;
        }

        parse_outcome set_float(data_chunk_t& chunk,
                       PGresult* result,
                       int row_index,
                       int column_index,
                       const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const char* val = PQgetvalue(result, row_index, column_index);
            char* end = nullptr;
            float value = std::strtof(val, &end);
            if (end == val) {
                // Conversion failed
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            chunk.set_value(column_index, row_index, value);
            return parse_outcome::parsed;
        }

        parse_outcome set_double(data_chunk_t& chunk,
                        PGresult* result,
                        int row_index,
                        int column_index,
                        const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const char* val = PQgetvalue(result, row_index, column_index);
            char* end = nullptr;
            double value = std::strtod(val, &end);
            if (end == val) {
                // Conversion failed
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            chunk.set_value(column_index, row_index, value);
            return parse_outcome::parsed;
        }

        parse_outcome set_string(data_chunk_t& chunk,
                        PGresult* result,
                        int row_index,
                        int column_index,
                        const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const char* val = PQgetvalue(result, row_index, column_index);
            chunk.set_value(column_index, row_index, std::string_view{val});
            return parse_outcome::parsed;
        }

        // The date/time family as the engine's own types, read off PostgreSQL's ISO text (every agent session runs
        // under DateStyle ISO, IntervalStyle postgres and TimeZone UTC — backend_agent_t::check_session — and a
        // timestamptz / timetz carries its offset). A value the engine's type has no room for — infinity, -infinity,
        // a year past the engine's range — is refused (out_of_range), never altered.
        template<typename T, std::optional<T> (*parse)(std::string_view)>
        parse_outcome set_temporal(data_chunk_t& chunk,
                                   PGresult* result,
                                   int row_index,
                                   int column_index,
                                   const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const std::string_view text{PQgetvalue(result, row_index, column_index)};
            auto value = parse(text);
            if (!value) {
                return text.find("infinity") != std::string_view::npos ? parse_outcome::out_of_range
                                                                       : parse_outcome::malformed;
            }
            chunk.data[column_index].set_value(row_index, std::move(*value));
            return parse_outcome::parsed;
        }

        // INTERVAL: as set_temporal; the engine's parser says which of the two refusals it is.
        parse_outcome set_interval(data_chunk_t& chunk,
                                   PGresult* result,
                                   int row_index,
                                   int column_index,
                                   const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const std::string_view text{PQgetvalue(result, row_index, column_index)};
            auto value = core::date::parse_interval(chunk.resource(), text);
            if (value.has_error()) {
                return value.error().type == core::error_code_t::numeric_value_out_of_range ||
                               text.find("infinity") != std::string_view::npos
                           ? parse_outcome::out_of_range
                           : parse_outcome::malformed;
            }
            chunk.data[column_index].set_value(row_index, std::move(value.value()));
            return parse_outcome::parsed;
        }

        parse_outcome set_bytea(data_chunk_t& chunk,
                       PGresult* result,
                       int row_index,
                       int column_index,
                       const types::complex_logical_type&) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            size_t len = 0;
            unsigned char* unescaped =
                PQunescapeBytea(reinterpret_cast<const unsigned char*>(PQgetvalue(result, row_index, column_index)),
                                &len);
            if (unescaped) {
                std::string blob(reinterpret_cast<char*>(unescaped), len);
                PQfreemem(unescaped);
                chunk.set_value(column_index, row_index, std::string_view{blob});
            } else {
                chunk.data[column_index].set_null(row_index, true);
            }
            return parse_outcome::parsed;
        }

        // A NUMERIC(p, s) value: the text PostgreSQL prints for it (exactly s fraction digits) read as
        // the unscaled integer of the column's DECIMAL, every digit kept. A constrained NUMERIC takes
        // NaN (never an infinity), which is the engine's DECIMAL NaN.
        parse_outcome set_decimal(data_chunk_t& chunk,
                         PGresult* result,
                         int row_index,
                         int column_index,
                         const types::complex_logical_type& type) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            const std::string_view text{PQgetvalue(result, row_index, column_index)};
            const auto* spec = type.extension_as<types::decimal_logical_type_extension>();
            if (text == "NaN") {
                set_decimal_raw(chunk.data[column_index],
                                row_index,
                                types::decimal_special::not_a_number(spec->stored_as()));
                return parse_outcome::parsed;
            }
            types::int128_t unscaled = 0;
            if (const auto outcome = components::casts::kernels::detail::parse_decimal(text,
                                                                                       spec->width(),
                                                                                       spec->scale(),
                                                                                       &unscaled);
                outcome != parse_outcome::parsed) {
                return outcome;
            }
            set_decimal_raw(chunk.data[column_index], row_index, unscaled);
            return parse_outcome::parsed;
        }

        // The ordinal of the enum entry named `key`, or nullopt for a key the type does not list.
        std::optional<int32_t> enum_ordinal_of(const types::complex_logical_type& type, std::string_view key) {
            const auto* extension = static_cast<const types::enum_logical_type_extension*>(type.extension());
            const auto& entries = extension->entries();
            auto it = std::find_if(entries.begin(), entries.end(), [key](const types::enum_entry_t& entry) {
                return entry.label == key;
            });
            if (it == entries.end()) {
                return std::nullopt;
            }
            return it->value;
        }

        parse_outcome set_enum(data_chunk_t& chunk,
                      PGresult* result,
                      int row_index,
                      int column_index,
                      const types::complex_logical_type& type) {
            if (PQgetisnull(result, row_index, column_index)) {
                chunk.data[column_index].set_null(row_index, true);
                return parse_outcome::parsed;
            }
            // A label the agent's pg_enum map lacks (ALTER TYPE … ADD VALUE since the map was read) is
            // refused, never read as NULL: a pushed-down `IS NULL` would count it otherwise.
            const char* val = PQgetvalue(result, row_index, column_index);
            const auto ordinal = enum_ordinal_of(type, std::string_view(val));
            if (!ordinal) {
                return parse_outcome::malformed;
            }
            chunk.set_value(column_index, row_index, *ordinal);
            return parse_outcome::parsed;
        }

        struct value_translator_t {
            rows_to_otterbrix conversion_func;
            types::complex_logical_type type;
        };

        // The precision and scale a NUMERIC column's type modifier declares (PQfmod): ((p << 16) | s)
        // + VARHDRSZ, the scale an 11-bit signed field since PostgreSQL 15 (NUMERIC(5, -2) and
        // NUMERIC(2, 5) are legal there); nullopt for an unconstrained NUMERIC (-1).
        std::optional<std::pair<long long, long long>> numeric_spec(int typmod) {
            constexpr int varhdrsz = 4;
            if (typmod < varhdrsz) {
                return std::nullopt;
            }
            const int modifier = typmod - varhdrsz;
            const long long precision = (modifier >> 16) & 0xffff;
            const long long scale = ((modifier & 0x7ff) ^ 1024) - 1024;
            return std::make_pair(precision, scale);
        }

        value_translator_t to_local_translator(Oid pg_type, int typmod, const char* column_name) {
            switch (pg_type) {
                case pg_oid::BOOLOID:
                    return {set_bool, {types::logical_type::BOOLEAN, column_name}};

                case pg_oid::INT2OID:
                    return {set_int16, {types::logical_type::SMALLINT, column_name}};

                case pg_oid::INT4OID:
                case pg_oid::OIDOID:
                    return {set_int32, {types::logical_type::INTEGER, column_name}};

                case pg_oid::INT8OID:
                    return {set_int64, {types::logical_type::BIGINT, column_name}};

                case pg_oid::FLOAT4OID:
                    return {set_float, {types::logical_type::FLOAT, column_name}};

                case pg_oid::FLOAT8OID:
                    return {set_double, {types::logical_type::DOUBLE, column_name}};

                // NUMERIC(p, s) is the engine's DECIMAL(p, s) when it can declare one (p <= 38,
                // 0 <= s <= p). Any other NUMERIC is carried as the exact text PostgreSQL prints:
                // a wider one, a scale outside 0..p, and the unconstrained NUMERIC, whose values each
                // keep their own scale (up to 16383 fraction digits) and up to 131072 integer
                // digits, so no DECIMAL(38, s) holds them without rounding or overflowing and
                // DOUBLE would round every one past 15 digits. It is also what PostgreSQL answers
                // for SUM(bigint) / SUM(numeric) / AVG(...) — conform_to_result reads that text
                // into the engine's result type with every digit it has.
                case pg_oid::NUMERICOID: {
                    if (const auto spec = numeric_spec(typmod)) {
                        if (auto decimal = decimal_type(spec->first, spec->second, column_name)) {
                            return {set_decimal, std::move(*decimal)};
                        }
                    }
                    return {set_string, {types::logical_type::TEXT, column_name}};
                }

                case pg_oid::CHAROID:
                case pg_oid::TEXTOID:
                case pg_oid::VARCHAROID:
                case pg_oid::UUIDOID:
                case pg_oid::JSONOID:
                case pg_oid::JSONBOID:
                    return {set_string, {types::logical_type::TEXT, column_name}};

                case pg_oid::DATEOID:
                    return {set_temporal<core::date::date_t, &core::date::parse_date>,
                            {types::logical_type::DATE, column_name}};
                case pg_oid::TIMEOID:
                    return {set_temporal<core::date::time_t, &core::date::parse_time>,
                            {types::logical_type::TIME, column_name}};
                case pg_oid::TIMETZOID:
                    return {set_temporal<core::date::timetz_t, &core::date::parse_timetz>,
                            {types::logical_type::TIME_TZ, column_name}};
                case pg_oid::TIMESTAMPOID:
                    return {set_temporal<core::date::timestamp_t, &core::date::parse_timestamp>,
                            {types::logical_type::TIMESTAMP, column_name}};
                case pg_oid::TIMESTAMPTZOID:
                    return {set_temporal<core::date::timestamptz_t, &core::date::parse_timestamptz>,
                            {types::logical_type::TIMESTAMP_TZ, column_name}};
                case pg_oid::INTERVALOID:
                    return {set_interval,
                            {types::logical_type::INTERVAL, column_name}};

                case pg_oid::BYTEAOID:
                    return {set_bytea, {types::logical_type::TEXT, column_name}};

                default: {
                    // Default to string for unknown types
                    return {set_string, {types::logical_type::TEXT, column_name}};
                }
            }
        }

    } // namespace

    core::result_wrapper_t<data_chunk_t> pg_to_chunk(std::pmr::memory_resource* resource, PGresult* result) {
        return pg_to_chunk(resource, result, pg_enum_oid_map{});
    }

    types::complex_logical_type pg_to_struct(std::pmr::memory_resource* resource, PGresult* result) {
        return pg_to_struct(resource, result, pg_enum_oid_map{});
    }

    namespace {
        std::optional<types::complex_logical_type> try_make_enum_type(std::pmr::memory_resource*,
                                                                      Oid pg_type,
                                                                      const char* column_name,
                                                                      const pg_enum_oid_map& enum_oids) {
            auto it = enum_oids.find(static_cast<unsigned int>(pg_type));
            if (it == enum_oids.end()) {
                return std::nullopt;
            }
            const auto& desc = it->second;
            std::vector<types::enum_entry_t> entries;
            entries.reserve(desc.values.size());
            int32_t counter = 0;
            for (const auto& v : desc.values) {
                entries.push_back(types::enum_entry_t{std::string{v}, counter++});
            }
            return types::complex_logical_type::create_enum(desc.typname, std::move(entries), column_name);
        }
    } // namespace

    core::result_wrapper_t<data_chunk_t>
    pg_to_chunk(std::pmr::memory_resource* resource, PGresult* result, const pg_enum_oid_map& enum_oids) {
        OTX_ZONE_N("tsl::pg_to_chunk");
        const int ncolumns = PQnfields(result);
        const size_t nrows = static_cast<size_t>(PQntuples(result));

        // The response's schema buffers are per-call temporaries: they die with
        // the call on every exit path, so they sit on a call-local monotonic
        // arena instead of the shared resource. The chunk copies the types
        // onto the caller's resource — it already outlived them before, when
        // they were function locals on that resource; error texts stay there.
        core::pmr::arena_resource_t arena{resource};
        std::pmr::vector<value_translator_t> translators(&arena);
        std::pmr::vector<types::complex_logical_type> types(&arena);
        translators.reserve(ncolumns);
        types.reserve(ncolumns);

        for (int col = 0; col < ncolumns; ++col) {
            const char* column_name = PQfname(result, col);
            Oid column_type = PQftype(result, col);

            if (auto enum_type = try_make_enum_type(resource, column_type, column_name, enum_oids)) {
                translators.emplace_back(value_translator_t{set_enum, std::move(*enum_type)});
            } else {
                translators.emplace_back(to_local_translator(column_type, PQfmod(result, col), column_name));
            }
            types.emplace_back(translators.back().type);
        }

        data_chunk_t chunk(resource, types, nrows);
        chunk.set_cardinality(nrows);

        for (size_t i = 0; i < nrows; i++) {
            for (int j = 0; j < ncolumns; j++) {
                const auto& translator = translators.at(static_cast<size_t>(j));
                if (const auto outcome =
                        translator.conversion_func(chunk, result, static_cast<int>(i), j, translator.type);
                    outcome != parse_outcome::parsed) {
                    std::pmr::string what{"pg_to_chunk: the value '", resource};
                    what.append(PQgetvalue(result, static_cast<int>(i), j));
                    what.append("' in row ");
                    what.append(std::to_string(i));
                    what.append(" of column '");
                    what.append(PQfname(result, j));
                    what.append(outcome == parse_outcome::out_of_range ? "' is out of the column's range"
                                                                       : "' has no reading as the column's type");
                    if (translator.conversion_func == &set_enum) {
                        what.append(": a label of the PostgreSQL enum ");
                        what.append(translator.type.type_name());
                        what.append(" added since its registration; the next startup registers it");
                    }
                    return core::error_t(outcome == parse_outcome::out_of_range
                                             ? core::error_code_t::numeric_value_out_of_range
                                             : core::error_code_t::invalid_text_representation,
                                         std::move(what));
                }
            }
        }
        return chunk;
    }

    types::complex_logical_type
    pg_to_struct(std::pmr::memory_resource* resource, PGresult* result, const pg_enum_oid_map& enum_oids) {
        OTX_ZONE_N("tsl::pg_to_struct");
        const int ncolumns = PQnfields(result);

        std::pmr::vector<types::complex_logical_type> fields(resource);
        fields.reserve(ncolumns);

        for (int col = 0; col < ncolumns; ++col) {
            const char* column_name = PQfname(result, col);
            Oid column_type = PQftype(result, col);

            if (auto enum_type = try_make_enum_type(resource, column_type, column_name, enum_oids)) {
                fields.emplace_back(std::move(*enum_type));
            } else {
                auto translator = to_local_translator(column_type, PQfmod(result, col), column_name);
                fields.emplace_back(std::move(translator.type));
            }
        }

        return types::complex_logical_type::create_struct("", std::move(fields));
    }

} // namespace tsl
