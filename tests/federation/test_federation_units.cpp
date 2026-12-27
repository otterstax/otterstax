// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "federation_fixture.hpp"

#include "backends/common/remote_names.hpp"
#include "backends/common/cast_fallback.hpp"

#include <components/casts/default_casts.hpp>

using namespace fedtest;

namespace {
    struct casts_t {
        std::pmr::synchronized_pool_resource resource;
        components::casts::cast_registry_t registry{&resource};
        casts_t() { components::casts::register_default_casts(registry); }
    };
} // namespace

TEST_CASE("adapt_preloaded_chunk: a column of another type is cast to the declared one and named") {
    casts_t casts;
    auto chunk = chunk_of(&casts.resource,
                          {column("x", logical_type::BIGINT), column("t", logical_type::TEXT)},
                          {{std::int64_t{7}, std::string{"12"}}});
    const std::vector<complex_logical_type> declared{column("a", logical_type::BIGINT),
                                                     column("b", logical_type::BIGINT)};
    auto adapted = bk::adapt_preloaded_chunk(&casts.resource, casts.registry, "SELECT", declared, {}, false, std::move(chunk));
    REQUIRE_FALSE(adapted.has_error());
    REQUIRE(adapted.value().size() == 1);
    const auto& out = adapted.value().front();
    CHECK(out.data[1].type().type() == logical_type::BIGINT);
    CHECK(out.data[1].get_value<std::int64_t>(0) == 12);
    CHECK(out.data[0].type().alias() == "a");
}

TEST_CASE("adapt_preloaded_chunk: another column count is datatype_mismatch") {
    casts_t casts;
    auto chunk = chunk_of(&casts.resource, {column("x", logical_type::BIGINT)}, {{std::int64_t{1}}});
    const std::vector<complex_logical_type> declared{column("a", logical_type::BIGINT),
                                                     column("b", logical_type::BIGINT)};
    auto adapted = bk::adapt_preloaded_chunk(&casts.resource, casts.registry, "SELECT", declared, {}, false, std::move(chunk));
    REQUIRE(adapted.has_error());
    CHECK(adapted.error().type == core::error_code_t::datatype_mismatch);
}

TEST_CASE("adapt_preloaded_chunk: a text that is no number is the cast's refusal") {
    casts_t casts;
    auto chunk = chunk_of(&casts.resource, {column("x", logical_type::TEXT)}, {{std::string{"abc"}}});
    const std::vector<complex_logical_type> declared{column("a", logical_type::BIGINT)};
    auto adapted = bk::adapt_preloaded_chunk(&casts.resource, casts.registry, "SELECT", declared, {}, false, std::move(chunk));
    CHECK(adapted.has_error());
}

TEST_CASE("cast_column_fallback: casts one column and preserves declared alias") {
    casts_t casts;
    auto chunk = chunk_of(&casts.resource, {column("raw", logical_type::TEXT)}, {{std::string{"42"}}});
    auto converted = bk::cast_column_fallback(&casts.resource,
                                              casts.registry,
                                              "SELECT",
                                              0,
                                              column("answer", logical_type::BIGINT),
                                              {},
                                              chunk.data[0],
                                              1);
    REQUIRE_FALSE(converted.has_error());
    CHECK(converted.value().type().type() == logical_type::BIGINT);
    CHECK(converted.value().type().alias() == "answer");
    CHECK(converted.value().get_value<std::int64_t>(0) == 42);
}

TEST_CASE("backends: max_rows_per_write per dialect") {
    CHECK(bk::max_rows_per_write(backend_type_t::PostgreSQL) == 1000);
    CHECK(bk::max_rows_per_write(backend_type_t::MySQL) == 1000);
    CHECK(bk::max_rows_per_write(backend_type_t::ClickHouse) == 10000);
}

TEST_CASE("the map open_engine takes: one address per connection, its own actor's") {
    fedtest::fed_stack_t stack({{"a", backend_type_t::PostgreSQL, "shop", "public"},
                                {"b", backend_type_t::MySQL, "bill", ""},
                                {"c", backend_type_t::ClickHouse, "ev", ""}});
    stack.open();
    std::vector<bk::backend_actor_t*> actors;
    for (const char* name : {"a", "b", "c"}) {
        auto address = stack.actor(name).backend_address();
        CHECK(address.connection == name);
        CHECK(address.address != actor_zeta::address_t::empty_address());
        actors.push_back(&stack.actor(name));
    }
    CHECK(actors[0] != actors[1]);
    CHECK(actors[1] != actors[2]);
    CHECK(actors[0]->backend_address().address != actors[1]->backend_address().address);
    CHECK(actors[1]->backend_address().address != actors[2]->backend_address().address);
}
