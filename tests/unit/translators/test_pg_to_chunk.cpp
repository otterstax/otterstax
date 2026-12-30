// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

// PGresult objects are manufactured without a connection: tuples through libpq's
// public PQsetResultAttrs / PQsetvalue (see pg_result_fixture.cpp).

#include "backends/postgresql/chunk_converter.hpp"
#include "pg_result_fixture.hpp"
#include "../../mock/cell.hpp"

#include <catch2/catch_all.hpp>
#include <components/casts/default_casts.hpp>

#include <libpq-fe.h>

#include <cstdint>
#include <memory_resource>
#include <string_view>

using namespace components::types;
using otterstax::test::make_tuples_result;
using otterstax::test::pg_column;
using otterstax::test::pg_result_guard;
namespace bk_pg = otterstax::backends::postgresql;

namespace {
    constexpr Oid INT4OID = 23;
    constexpr Oid INT8OID = 20;
    constexpr Oid TEXTOID = 25;
    constexpr Oid NUMERICOID = 1700;

    constexpr int numeric_typmod(int precision, int scale) { return ((precision << 16) | (scale & 0x7ff)) + 4; }

    core::result_wrapper_t<components::vector::data_chunk_t>
    pg_to_single_chunk(std::pmr::memory_resource* res, PGresult* result, const bk_pg::pg_enum_oid_map& enums = {}) {
        components::casts::cast_registry_t casts(res);
        components::casts::register_default_casts(casts);
        auto pages = bk_pg::convert_result_to_pages(res, casts, "SELECT", result, enums, {}, {}, true);
        if (pages.has_error()) {
            return pages.error();
        }
        if (pages.value().empty()) {
            std::pmr::vector<complex_logical_type> empty_types(res);
            components::vector::data_chunk_t empty(res, empty_types, 1);
            empty.set_cardinality(0);
            return empty;
        }
        REQUIRE(pages.value().size() == 1);
        return std::move(pages.value().front());
    }

    components::types::int128_t unscaled_of(const otterstax::test::cell_t& value) {
        switch (value.type().to_physical_type()) {
            case physical_type::INT16:
                return value.value<int16_t>();
            case physical_type::INT32:
                return value.value<int32_t>();
            case physical_type::INT64:
                return value.value<int64_t>();
            default:
                return value.value<components::types::int128_t>();
        }
    }
} // namespace

TEST_CASE("pg_to_struct: empty PGresult produces empty STRUCT") {
    pg_result_guard g(PQmakeEmptyPGresult(nullptr, PGRES_TUPLES_OK));
    REQUIRE(g.get() != nullptr);
    bk_pg::pg_enum_oid_map empty_map;

    auto s = bk_pg::result_to_struct(std::pmr::new_delete_resource(), g.get(), empty_map);

    REQUIRE(s.type() == logical_type::STRUCT);
    REQUIRE(s.child_types().empty());
}

TEST_CASE("pg_to_struct: column names and types come from the result attributes") {
    pg_result_guard g(make_tuples_result({{"id", INT4OID}, {"label", TEXTOID}}, {}));
    bk_pg::pg_enum_oid_map empty_map;

    auto s = bk_pg::result_to_struct(std::pmr::new_delete_resource(), g.get(), empty_map);

    REQUIRE(s.child_types().size() == 2);
    REQUIRE(s.child_types()[0].alias() == "id");
    REQUIRE(s.child_types()[0].type() == logical_type::INTEGER);
    REQUIRE(s.child_types()[1].alias() == "label");
    REQUIRE(s.child_types()[1].type() == logical_type::TEXT);
}

TEST_CASE("pg_to_chunk: empty PGresult produces zero-page result") {
    pg_result_guard g(PQmakeEmptyPGresult(nullptr, PGRES_TUPLES_OK));
    auto* res = std::pmr::new_delete_resource();
    components::casts::cast_registry_t casts(res);
    components::casts::register_default_casts(casts);
    bk_pg::pg_enum_oid_map empty_map;

    auto pages = bk_pg::convert_result_to_pages(res, casts, "SELECT", g.get(), empty_map, {}, {}, true);
    REQUIRE_FALSE(pages.has_error());
    REQUIRE(pages.value().empty());
}

TEST_CASE("pg_to_chunk: tuples are converted by column type, NULL cells stay NULL") {
    pg_result_guard g(make_tuples_result({{"id", INT4OID}, {"big", INT8OID}, {"label", TEXTOID}},
                                         {{"1", "10000000000", "one"},
                                          {"2", nullptr, "two"},
                                          {nullptr, "3", nullptr}}));
    auto* res = std::pmr::new_delete_resource();

    auto converted = pg_to_single_chunk(res, g.get());
    REQUIRE_FALSE(converted.has_error());
    const auto& chunk = converted.value();
    REQUIRE(chunk.column_count() == 3);
    REQUIRE(chunk.size() == 3);
    REQUIRE(otterstax::test::cell(chunk, 0, 0).value<int32_t>() == 1);
    REQUIRE(otterstax::test::cell(chunk, 1, 0).value<int64_t>() == 10000000000LL);
    REQUIRE(otterstax::test::cell(chunk, 2, 0).value<std::string_view>() == "one");
    REQUIRE(otterstax::test::cell(chunk, 0, 1).value<int32_t>() == 2);
    REQUIRE(otterstax::test::cell(chunk, 1, 1).is_null());
    REQUIRE(otterstax::test::cell(chunk, 2, 1).value<std::string_view>() == "two");
    REQUIRE(otterstax::test::cell(chunk, 0, 2).is_null());
    REQUIRE(otterstax::test::cell(chunk, 1, 2).value<int64_t>() == 3);
    REQUIRE(otterstax::test::cell(chunk, 2, 2).is_null());
}

TEST_CASE("pg_to_chunk: NUMERIC of at most 38 digits is the engine's DECIMAL of its precision and scale") {
    auto* res = std::pmr::new_delete_resource();
    pg_result_guard g(make_tuples_result({{"price", NUMERICOID, numeric_typmod(12, 2)},
                                          {"wide", NUMERICOID, numeric_typmod(38, 10)},
                                          {"whole", NUMERICOID, numeric_typmod(5, 0)}},
                                         {{"1234.50", "1234567890123456789012345678.0123456789", "-42"},
                                          {"-0.05", "-0.0000000001", "0"},
                                          {"NaN", nullptr, "99999"}}));
    bk_pg::pg_enum_oid_map empty_map;
    const auto schema = bk_pg::result_to_struct(res, g.get(), empty_map);
    auto converted = pg_to_single_chunk(res, g.get());
    REQUIRE_FALSE(converted.has_error());
    const auto& chunk = converted.value();
    const auto types = chunk.types();
    REQUIRE(types.size() == 3);
    const std::vector<std::pair<int, int>> specs{{12, 2}, {38, 10}, {5, 0}};
    for (size_t col = 0; col < 3; ++col) {
        REQUIRE(types[col].type() == logical_type::DECIMAL);
        const auto* spec = types[col].extension_as<decimal_logical_type_extension>();
        REQUIRE(spec->width() == specs[col].first);
        REQUIRE(spec->scale() == specs[col].second);
        REQUIRE(schema.child_types()[col] == types[col]);
    }
    REQUIRE(unscaled_of(otterstax::test::cell(chunk, 0, 0)) == 123450);
    REQUIRE(unscaled_of(otterstax::test::cell(chunk, 0, 1)) == -5);
    const auto* price = types[0].extension_as<decimal_logical_type_extension>();
    REQUIRE(unscaled_of(otterstax::test::cell(chunk, 0, 2)) == decimal_special::not_a_number(price->stored_as()));
    components::types::int128_t wide = 0;
    for (char digit : std::string_view{"12345678901234567890123456780123456789"}) {
        wide = wide * 10 + (digit - '0');
    }
    REQUIRE(unscaled_of(otterstax::test::cell(chunk, 1, 0)) == wide);
    REQUIRE(unscaled_of(otterstax::test::cell(chunk, 1, 1)) == -1);
    REQUIRE(otterstax::test::cell(chunk, 1, 2).is_null());
    REQUIRE(unscaled_of(otterstax::test::cell(chunk, 2, 0)) == -42);
    REQUIRE(unscaled_of(otterstax::test::cell(chunk, 2, 2)) == 99999);
}

TEST_CASE("pg_to_chunk: a NUMERIC wider than the engine's DECIMAL is carried as its exact text") {
    auto* res = std::pmr::new_delete_resource();
    pg_result_guard g(make_tuples_result({{"free", NUMERICOID},
                                          {"wide", NUMERICOID, numeric_typmod(50, 2)},
                                          {"negative_scale", NUMERICOID, numeric_typmod(5, -2)}},
                                         {{"0.333333333333333333333333",
                                           "123456789012345678901234567890123456789012345678.90",
                                           "12300"},
                                          {"7", "-1.00", "-100"}}));
    bk_pg::pg_enum_oid_map empty_map;
    const auto schema = bk_pg::result_to_struct(res, g.get(), empty_map);
    auto converted = pg_to_single_chunk(res, g.get());
    REQUIRE_FALSE(converted.has_error());
    const auto& chunk = converted.value();
    for (size_t col = 0; col < 3; ++col) {
        REQUIRE(chunk.types()[col].type() == logical_type::TEXT);
        REQUIRE(schema.child_types()[col].type() == logical_type::TEXT);
    }
    REQUIRE(otterstax::test::cell(chunk, 0, 0).value<std::string_view>() == "0.333333333333333333333333");
    REQUIRE(otterstax::test::cell(chunk, 1, 0).value<std::string_view>() ==
            "123456789012345678901234567890123456789012345678.90");
    REQUIRE(otterstax::test::cell(chunk, 2, 1).value<std::string_view>() == "-100");
}

TEST_CASE("pg_to_chunk: a NUMERIC value past its declared precision is numeric_value_out_of_range") {
    auto* res = std::pmr::new_delete_resource();
    pg_result_guard g(make_tuples_result({{"price", NUMERICOID, numeric_typmod(4, 2)}}, {{"123.45"}}));
    auto converted = pg_to_single_chunk(res, g.get());
    REQUIRE(converted.has_error());
    REQUIRE(converted.error().type == core::error_code_t::numeric_value_out_of_range);
    REQUIRE(std::string{converted.error().what.c_str()}.find("price") != std::string::npos);
}

TEST_CASE("pg_to_chunk: date and time columns are the engine's temporal types") {
    pg_result_guard g(make_tuples_result({{"d", 1082}, {"t", 1083}, {"ttz", 1266}, {"ts", 1114}, {"tz", 1184}, {"iv", 1186}},
                                         {{"2026-01-02",
                                           "10:11:12.25",
                                           "10:00:00+03",
                                           "2026-01-02 10:00:00.5",
                                           "2026-01-02 13:00:00+03",
                                           "2 mons 3 days 04:00:00"},
                                          {nullptr, nullptr, nullptr, nullptr, nullptr, nullptr}}));
    auto* res = std::pmr::new_delete_resource();
    bk_pg::pg_enum_oid_map empty_map;
    auto schema = bk_pg::result_to_struct(res, g.get(), empty_map);
    REQUIRE(schema.child_types().size() == 6);
    using LT = components::types::logical_type;
    CHECK(schema.child_types()[0].type() == LT::DATE);
    CHECK(schema.child_types()[1].type() == LT::TIME);
    CHECK(schema.child_types()[2].type() == LT::TIME_TZ);
    CHECK(schema.child_types()[3].type() == LT::TIMESTAMP);
    CHECK(schema.child_types()[4].type() == LT::TIMESTAMP_TZ);
    CHECK(schema.child_types()[5].type() == LT::INTERVAL);
    auto converted = pg_to_single_chunk(res, g.get());
    INFO((converted.has_error() ? std::string{converted.error().what.c_str()} : std::string{}));
    REQUIRE_FALSE(converted.has_error());
    const auto& chunk = converted.value();
    CHECK(chunk.data[0].get_value<core::date::date_t>(0).value.count() == 9498);
    CHECK(chunk.data[1].get_value<core::date::time_t>(0).value.count() == 36'672'250'000);
    CHECK(chunk.data[2].get_value<core::date::timetz_t>(0).zone.count() == 10800);
    CHECK(chunk.data[3].get_value<core::date::timestamp_t>(0).value.count() == 9498LL * 86'400'000'000 + 36'000'500'000);
    CHECK(chunk.data[4].get_value<core::date::timestamptz_t>(0).value.count() ==
          9498LL * 86'400'000'000 + 36'000'000'000);
    const auto interval = chunk.data[5].get_value<core::date::interval_t>(0);
    CHECK(interval.month.count() == 2);
    CHECK(interval.day.count() == 3);
    CHECK(interval.time.count() == 14'400'000'000);
    for (std::size_t column = 0; column < 6; ++column) {
        CHECK(chunk.data[column].is_null(1));
    }

    pg_result_guard infinite(make_tuples_result({{"ts", 1114}}, {{"infinity"}}));
    auto refused = pg_to_single_chunk(res, infinite.get());
    REQUIRE(refused.has_error());
    CHECK(std::string{refused.error().what.c_str()}.find("ts") != std::string::npos);
}

TEST_CASE("pg_to_chunk: a uuid column is the engine's UUID") {
    auto* res = std::pmr::new_delete_resource();
    constexpr Oid uuid_oid = 2950;
    SECTION("values and NULL") {
        pg_result_guard g(
            make_tuples_result({{"id", uuid_oid}}, {{"01234567-89ab-cdef-fedc-ba9876543210"}, {nullptr}}));
        bk_pg::pg_enum_oid_map empty_map;
        CHECK(bk_pg::result_to_struct(res, g.get(), empty_map).child_types()[0].type() == logical_type::UUID);
        auto converted = pg_to_single_chunk(res, g.get());
        REQUIRE_FALSE(converted.has_error());
        const auto& chunk = converted.value();
        REQUIRE(chunk.types()[0].type() == logical_type::UUID);
        CHECK(chunk.data[0].get_value<components::types::uint128_t>(0) ==
              absl::MakeUint128(0x0123456789abcdefULL, 0xfedcba9876543210ULL));
        CHECK(chunk.data[0].is_null(1));
    }
    SECTION("a malformed value names its column") {
        pg_result_guard g(make_tuples_result({{"id", uuid_oid}}, {{"nope"}}));
        auto converted = pg_to_single_chunk(res, g.get());
        REQUIRE(converted.has_error());
        CHECK(std::string{converted.error().what.c_str()}.find("id") != std::string::npos);
    }
}

TEST_CASE("pg_to_chunk: enum labels") {
    auto* res = std::pmr::new_delete_resource();
    constexpr Oid mood_oid = 16385;
    bk_pg::pg_enum_oid_map enums;
    enums[mood_oid] = bk_pg::pg_enum_descriptor{"mood", {"happy", "sad"}};

    SECTION("known labels and NULL") {
        pg_result_guard g(make_tuples_result({{"v", mood_oid}}, {{"sad"}, {nullptr}, {"happy"}}));
        auto converted = pg_to_single_chunk(res, g.get(), enums);
        REQUIRE_FALSE(converted.has_error());
        auto& chunk = converted.value();
        REQUIRE(chunk.size() == 3);
        REQUIRE(chunk.data[0].type().type() == logical_type::ENUM);
        CHECK(otterstax::test::cell(chunk, 0, 0).value<int32_t>() == 1);
        CHECK(otterstax::test::cell(chunk, 0, 1).is_null());
        CHECK(otterstax::test::cell(chunk, 0, 2).value<int32_t>() == 0);
    }
    SECTION("unknown label is refused") {
        pg_result_guard g(make_tuples_result({{"v", mood_oid}}, {{"happy"}, {"angry"}}));
        auto converted = pg_to_single_chunk(res, g.get(), enums);
        REQUIRE(converted.has_error());
        CHECK(converted.error().type == core::error_code_t::invalid_text_representation);
        const std::string what{converted.error().what.c_str()};
        CHECK(what.find("'angry'") != std::string::npos);
        CHECK(what.find("column 'v'") != std::string::npos);
        CHECK(what.find("mood") != std::string::npos);
    }
}
