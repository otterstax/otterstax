// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

// The registration of the connections' tables in otterbrix's catalog (catalog/registration.hpp):
// on the actor's registration session, without SQL to a backend; a restart brings the catalog in
// line with the discovery; a table created on the backend is registered after a statement missed it.

#include "federation_fixture.hpp"

#include "catalog/ownership.hpp"
#include "utility/server_version.hpp"

using namespace fedtest;

namespace {
    std::vector<connection_spec_t> three_backends() {
        return {{"Pg", backend_type_t::PostgreSQL, "shop", ""},
                {"my", backend_type_t::MySQL, "Bill", ""},
                {"ch", backend_type_t::ClickHouse, "ev", ""}};
    }

    void seed(fed_stack_t& stack) {
        stack.backend("Pg").add_table(
            {"shop",
             "Sales",
             "Orders",
             {column("Id", logical_type::BIGINT), column("Note", logical_type::TEXT)},
             {{std::int64_t{1}, std::string{"a"}}, {std::int64_t{2}, std::string{"b"}}}});
        stack.backend("my").add_table({"Bill",
                                       "",
                                       "Orders",
                                       {column("id", logical_type::BIGINT), column("Amount", logical_type::BIGINT)},
                                       {{std::int64_t{1}, std::int64_t{10}}}});
        stack.backend("ch").add_table(
            {"ev", "", "events", {column("id", logical_type::BIGINT)}, {{std::int64_t{7}}, {std::int64_t{8}}}});
    }

    std::size_t all_changes(fed_stack_t& stack) {
        return stack.backend("Pg").changes().size() + stack.backend("my").changes().size() +
               stack.backend("ch").changes().size();
    }
} // namespace

TEST_CASE("registration: discovered tables are catalog rows and no SQL reaches a backend") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    CHECK(all_changes(stack) == 0);
    CHECK(stack.backend("Pg").log().empty());

    // Lower case in otterbrix, the backend's spelling on the wire.
    auto pg = stack.ok("SELECT id, note FROM pg.sales.orders ORDER BY id;");
    CHECK(rows_of(pg) == std::vector<std::string>{"1|a", "2|b"});
    const auto reads = starting_with(stack.backend("Pg").log(), "scan ");
    REQUIRE_FALSE(reads.empty());
    CHECK(reads.front().find("\"Sales\".\"Orders\"") != std::string::npos);
    CHECK(reads.front().find("\"Id\"") != std::string::npos);

    auto my = stack.ok("SELECT amount FROM my.bill.orders;");
    CHECK(rows_of(my) == std::vector<std::string>{"10"});
    CHECK(starting_with(stack.backend("my").log(), "scan ").front().find("`Bill`.`Orders`") != std::string::npos);

    auto ch = stack.ok("SELECT count(*) FROM ch.ev.events;");
    CHECK(rows_of(ch).size() == 1);
    CHECK(all_changes(stack) == 0);
}

TEST_CASE("registration: a restart sends no DDL and keeps the backend spelling") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    stack.reopen();
    CHECK(all_changes(stack) == 0);
    auto pg = stack.ok("SELECT note FROM pg.sales.orders ORDER BY id;");
    CHECK(rows_of(pg) == std::vector<std::string>{"a", "b"});
    CHECK(starting_with(stack.backend("Pg").log(), "scan ").back().find("\"Sales\".\"Orders\"") != std::string::npos);
    CHECK(all_changes(stack) == 0);
}

TEST_CASE("registration: a restart drops a table the backend lost and follows a changed column") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    stack.backend("ch").drop_table("events");
    auto* orders = stack.backend("my").find("Orders");
    orders->columns = {column("id", logical_type::BIGINT), column("Total", logical_type::TEXT)};
    orders->rows = {{std::int64_t{1}, std::string{"x"}}};
    stack.reopen();
    CHECK(all_changes(stack) == 0);
    CHECK(stack.refused("SELECT * FROM ch.ev.events;").type == core::error_code_t::table_not_exists);
    static_cast<void>(stack.refused("SELECT amount FROM my.bill.orders;"));
    auto total = stack.ok("SELECT total FROM my.bill.orders;");
    CHECK(rows_of(total) == std::vector<std::string>{"x"});
    CHECK(starting_with(stack.backend("my").log(), "scan ").back().find("`Total`") != std::string::npos);
}

TEST_CASE("registration: a connection unreachable at startup keeps its tables") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    stack.backend("Pg").drop_table("Orders");
    stack.reopen(std::set<std::string>{"my", "ch"});
    // Still in the catalog: the statement reaches the backend, which answers it.
    auto refused = stack.refused("SELECT id FROM pg.sales.orders;");
    CHECK(refused.type == core::error_code_t::undefined_object);
}

TEST_CASE("registration: a table created on the backend is registered after a statement missed it") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    stack.backend("my").add_table(
        {"Bill", "", "fresh", {column("k", logical_type::BIGINT)}, {{std::int64_t{5}}, {std::int64_t{6}}}});
    auto missed = stack.refused("SELECT k FROM my.bill.fresh ORDER BY k;");
    const qualified_name_t written{core::dbname_t{"my"}, core::schema_t{"bill"}, core::relname_t{"fresh"}};
    const auto connections = stack.connections();
    auto target = cat::registration_target(missed, written, connections);
    REQUIRE(target.has_value());
    CHECK(target->second.database.t == "bill");
    // The connection's actor discovers the table on one of its agents (the agent's MySQL discovery
    // over the fake server's result sets), answering the test thread through a future.
    auto [needs_sched, future] = actor_zeta::send(target->first.actor, &fed::alias_actor_t::discover, target->second);
    static_cast<void>(needs_sched);
    auto discovered = wait_ready(std::move(future));
    INFO((discovered.has_error() ? std::string{discovered.error().what} : std::string{}));
    REQUIRE_FALSE(discovered.has_error());
    REQUIRE(discovered.value().size() == 1);
    CHECK(discovered.value().front().name.collection.t == "fresh");
    for (auto& plan : cat::registration_plans(stack.resource(), target->first, discovered.value())) {
        auto cursor = stack.dispatcher()->execute_plan(stack.registration_session(), std::move(plan));
        const std::string why = cursor->is_error() ? std::string{cursor->get_error().what} : std::string{};
        INFO(why);
        REQUIRE(cursor->is_success());
    }
    CHECK(rows_of(stack.ok("SELECT k FROM my.bill.fresh ORDER BY k;")) == std::vector<std::string>{"5", "6"});
    CHECK(stack.backend("my").changes().empty());

    // Not the federation's: a local three-part name, another error, an unknown connection.
    CHECK_FALSE(cat::registration_target(
                    missed,
                    qualified_name_t{core::dbname_t{"bill"}, core::schema_t{"public"}, core::relname_t{"x"}},
                    connections)
                    .has_value());
    CHECK_FALSE(cat::registration_target(core::error_t{core::error_code_t::datatype_mismatch, std::pmr::string{"x"}},
                                         written,
                                         connections)
                    .has_value());
    CHECK_FALSE(cat::registration_target(
                    missed,
                    qualified_name_t{core::dbname_t{"nobody"}, core::schema_t{"bill"}, core::relname_t{"x"}},
                    connections)
                    .has_value());
}

TEST_CASE("registration: the host table keeps the backend's spelling with its container") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    auto names = stack.ok("SELECT remote_name, remote_container FROM federation.public.remote_names WHERE attoid = 0 "
                          "ORDER BY remote_name, remote_container;");
    CHECK(rows_of(names) == std::vector<std::string>{"Orders|Bill", "Orders|Sales", "events|ev"});
    auto columns = stack.ok("SELECT remote_name FROM federation.public.remote_names WHERE attoid <> 0 AND "
                            "remote_container IS NULL ORDER BY remote_name;");
    CHECK(rows_of(columns) == std::vector<std::string>{"Amount", "Id", "Note", "id", "id"});
}

TEST_CASE("registration: PostgreSQL without a configured schema registers every user schema") {
    for (const std::string configured : {"", "b"}) {
        INFO("schema: '" << configured << "'");
        fed_stack_t stack({{"pg", backend_type_t::PostgreSQL, "shop", configured}});
        stack.backend("pg").add_table({"shop", "a", "t1", {column("x", logical_type::BIGINT)}, {{std::int64_t{1}}}});
        stack.backend("pg").add_table({"shop", "b", "t2", {column("y", logical_type::BIGINT)}, {{std::int64_t{2}}}});
        stack.open();
        auto listed =
            stack.ok("SELECT n.nspname, c.relname FROM pg_catalog.pg_database d JOIN pg_catalog.pg_namespace n "
                     "ON n.nspdatabase = d.oid JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid WHERE "
                     "d.datconnection = 'pg' AND c.relkind = 'r' ORDER BY c.relname;");
        if (configured.empty()) {
            CHECK(rows_of(listed) == std::vector<std::string>{"a|t1", "b|t2"});
            CHECK(rows_of(stack.ok("SELECT x FROM pg.a.t1;")) == std::vector<std::string>{"1"});
        } else {
            CHECK(rows_of(listed) == std::vector<std::string>{"b|t2"});
        }
        CHECK(rows_of(stack.ok("SELECT y FROM pg.b.t2;")) == std::vector<std::string>{"2"});
    }
}

TEST_CASE("registration: one PostgreSQL connection joins tables from two schemas") {
    fed_stack_t stack({{"pg", backend_type_t::PostgreSQL, "shop", ""}});
    stack.backend("pg").add_table(
        {"shop", "a", "t1", {column("id", logical_type::BIGINT)}, {{std::int64_t{1}}, {std::int64_t{2}}}});
    stack.backend("pg").add_table(
        {"shop", "b", "t2", {column("id", logical_type::BIGINT)}, {{std::int64_t{2}}, {std::int64_t{3}}}});
    // The JOIN of the connection is offered whole; the fake cannot compute it — answer the row
    // the ON picks out of the canned tables.
    stack.backend("pg").on_scan(
        [](const std::string& sql,
           std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
            if (sql.find(" JOIN ") == std::string::npos) {
                return std::nullopt;
            }
            return chunk_of(resource,
                            {column("id", logical_type::BIGINT), column("id", logical_type::BIGINT)},
                            {{std::int64_t{2}, std::int64_t{2}}});
        });
    stack.open();
    CHECK(rows_of(stack.ok("SELECT a.id, b.id FROM pg.a.t1 a JOIN pg.b.t2 b ON a.id = b.id;")) ==
          std::vector<std::string>{"2|2"});
}

TEST_CASE("registration: a restart keeps a table a local view holds and starts") {
    fed_stack_t stack({{"pg", backend_type_t::PostgreSQL, "shop", "public"}});
    stack.backend("pg").add_table({"shop",
                                   "public",
                                   "t",
                                   {column("id", logical_type::BIGINT), column("note", logical_type::TEXT)},
                                   {{std::int64_t{1}, std::string{"a"}}}});
    stack.backend("pg").add_table({"shop", "public", "u", {column("id", logical_type::BIGINT)}, {{std::int64_t{9}}}});
    stack.backend("pg").add_table({"shop", "public", "w", {column("k", logical_type::BIGINT)}, {{std::int64_t{3}}}});
    stack.open();
    stack.ok("CREATE DATABASE lv;");
    stack.ok("CREATE VIEW lv.public.of_u AS SELECT id FROM pg.public.u;");
    stack.ok("CREATE VIEW lv.public.of_note AS SELECT note FROM pg.public.t;");
    // The backend lost u, and t's note changed its type; w is gone too, with no view over it.
    stack.backend("pg").drop_table("u");
    stack.backend("pg").drop_table("w");
    auto* t = stack.backend("pg").find("t");
    t->columns = {column("id", logical_type::BIGINT), column("note", logical_type::BIGINT)};
    t->rows = {{std::int64_t{1}, std::int64_t{5}}};
    // The DROP TABLE / DROP COLUMN the views refuse (RESTRICT) are warnings: the server starts.
    stack.reopen();
    CHECK(stack.backend("pg").changes().empty());
    // Kept as the catalog had them: still there, the backend answers their reads.
    static_cast<void>(stack.refused("SELECT id FROM pg.public.u;"));
    CHECK(stack.refused("SELECT * FROM pg.public.w;").type == core::error_code_t::table_not_exists);
    CHECK(rows_of(stack.ok("SELECT id FROM pg.public.t;")) == std::vector<std::string>{"1"});
}

// A connection is one engine database of its own (a MySQL connection's is `def`, its databases that
// database's schemas), and its alias is the first part of its names: a local database named as one of
// its namespaces answers its own rows, the alias itself is no free local database name, and neither
// captures the other's names.
TEST_CASE("names: a local table never answers a connection's name, nor the connection a local one") {
    fed_stack_t stack({{"sales", backend_type_t::MySQL, "bill", ""}});
    stack.backend("sales").add_table({"bill",
                                      "",
                                      "orders",
                                      {column("id", logical_type::BIGINT)},
                                      {{std::int64_t{1}}, {std::int64_t{2}}, {std::int64_t{3}}}});
    stack.open();
    stack.ok("CREATE DATABASE bill;");
    stack.ok("CREATE TABLE bill.public.orders (id BIGINT);");
    stack.ok("INSERT INTO bill.public.orders (id) VALUES (77);");
    CHECK(stack.refused("CREATE DATABASE sales;").type == core::error_code_t::database_already_exists);
    stack.backend("sales").clear();

    CHECK(rows_of(stack.ok("SELECT id FROM sales.bill.orders ORDER BY id;")) ==
          std::vector<std::string>{"1", "2", "3"});
    CHECK(starting_with(stack.backend("sales").log(), "scan ").size() == 1);
    stack.backend("sales").clear();

    CHECK(rows_of(stack.ok("SELECT id FROM bill.public.orders;")) == std::vector<std::string>{"77"});
    // The local database bill has no schema bill, and the connection is not asked.
    CHECK(stack.refused("SELECT id FROM bill.bill.orders;").type == core::error_code_t::table_not_exists);
    // Two parts are schema.table of the session's place (main.public): main has no schema bill.
    CHECK(stack.refused("SELECT id FROM bill.orders;").type == core::error_code_t::table_not_exists);
    CHECK(stack.refused("SELECT id FROM sales.public.orders;").type == core::error_code_t::table_not_exists);
    CHECK(stack.backend("sales").log().empty());

    auto databases = stack.ok("SELECT datname, datconnection FROM pg_catalog.pg_database "
                              "WHERE datname IN ('bill', 'def', 'sales') ORDER BY datname;");
    CHECK(rows_of(databases) == std::vector<std::string>{"bill|", "def|sales"});
}

// A connection whose config.yaml names one `table:` is that table only: a miss of any other name of
// it is no registration target (the statement's own error answers, no discovery is asked), the
// configured table is one — MySQL by its database, PostgreSQL by its configured schema too.
TEST_CASE("registration: a connection configured with one table is a target for that table alone") {
    fed_stack_t stack({{"my", backend_type_t::MySQL, "Bill", "", 2, "Orders"},
                       {"pg", backend_type_t::PostgreSQL, "shop", "Sales", 2, "Orders"}});
    for (const char* table : {"Orders", "other"}) {
        stack.backend("my").add_table({"Bill", "", table, {column("id", logical_type::BIGINT)}, {{std::int64_t{1}}}});
        stack.backend("pg").add_table(
            {"shop", "Sales", table, {column("id", logical_type::BIGINT)}, {{std::int64_t{2}}}});
    }
    stack.open();
    // The startup discovery is scoped by the table: only it is in the catalog.
    CHECK(rows_of(stack.ok("SELECT id FROM my.bill.orders;")) == std::vector<std::string>{"1"});
    CHECK(rows_of(stack.ok("SELECT id FROM pg.sales.orders;")) == std::vector<std::string>{"2"});
    const auto connections = stack.connections();

    auto missed = stack.refused("SELECT id FROM my.bill.other;");
    CHECK(missed.type == core::error_code_t::table_not_exists);
    const auto name = [](const char* connection, const char* ns, const char* table) {
        return qualified_name_t{core::dbname_t{connection}, core::schema_t{ns}, core::relname_t{table}};
    };
    CHECK_FALSE(cat::registration_target(missed, name("my", "bill", "other"), connections).has_value());
    CHECK_FALSE(cat::registration_target(missed, name("pg", "sales", "other"), connections).has_value());

    // The configured table, written in any case, is the target (a table the startup did not find).
    auto mine = cat::registration_target(missed, name("my", "bill", "orders"), connections);
    REQUIRE(mine.has_value());
    CHECK(mine->second.collection.t == "Orders");
    auto pg = cat::registration_target(missed, name("pg", "sales", "orders"), connections);
    REQUIRE(pg.has_value());
    CHECK(pg->second.schema.t == "Sales");
    CHECK(pg->second.collection.t == "Orders");
}

TEST_CASE("registration: version() is registered in local.public at every startup") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    const std::vector<std::string> version{std::string{otterstax::version_text}};
    auto check_version = [&] {
        stack.ok("SET search_path = 'local.public';");
        CHECK(rows_of(stack.ok("SELECT version();")) == version);
        CHECK(rows_of(stack.ok("SELECT local.public.version();")) == version);
    };
    check_version();
    // The pg_proc rows outlive the process, the kernel does not: a restart registers it again over them.
    stack.reopen();
    check_version();
    CHECK(all_changes(stack) == 0);
}

TEST_CASE("registration: a startup without local.public leaves the host's functions out") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    stack.ok("SET search_path = 'local.public';");
    stack.ok("DROP SCHEMA public CASCADE;");
    // The next start registers the connections all the same; version() has no schema to go into.
    stack.reopen();
    CHECK(rows_of(stack.ok("SELECT id FROM pg.sales.orders ORDER BY id;")) == std::vector<std::string>{"1", "2"});
    CHECK(stack.refused("SELECT local.public.version();").contains_error());
}

// otterbrix scopes a pg_catalog-qualified call to the built-ins only (executor.cpp register_call_schemas /
// scope_calls complete only an unqualified call with the place's schema), so a host function is out of its reach.
// SQLAlchemy's PostgreSQL dialects send exactly this in initialize().
TEST_CASE("registration: pg_catalog.version() reaches the host's version()", "[.engine-defect-pgcatalog-udf]") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    stack.ok("SET search_path = 'local.public';");
    CHECK(rows_of(stack.ok("SELECT pg_catalog.version();")) ==
          std::vector<std::string>{std::string{otterstax::version_text}});
}

// Straight against the engine (OtterStax's parser and its give_fromless_filters_a_row left out): a query block without
// FROM that filters answers as PostgreSQL does, at any depth. An older otterbrix aborted the process on it.
TEST_CASE("registration: a block without FROM that filters runs on the engine", "[engine-defect-fromless-where]") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    stack.ok("SET search_path = 'local.public';");
    using rows_t = std::vector<std::string>;
    CHECK(rows_of(stack.ok("SELECT 1 WHERE true;")) == rows_t{"1"});
    CHECK(rows_of(stack.ok("SELECT 1 WHERE false;")).empty());
    CHECK(rows_of(stack.ok("SELECT count(*) WHERE false;")) == rows_t{"0"});
    CHECK(rows_of(stack.ok("SELECT (SELECT 7 WHERE true);")) == rows_t{"7"});
    CHECK(rows_of(stack.ok("SELECT 1 WHERE EXISTS (SELECT 1 WHERE true);")) == rows_t{"1"});
    CHECK(rows_of(stack.ok("SELECT 1 UNION ALL SELECT 2 WHERE false;")) == rows_t{"1"});
    CHECK(rows_of(stack.ok("WITH a AS (SELECT 3 AS x WHERE 1 = 1) SELECT x FROM a;")) == rows_t{"3"});
    CHECK(rows_of(stack.ok("SELECT x FROM (SELECT 1 AS x WHERE true) s;")) == rows_t{"1"});
}

// config.yaml's service.timezone is the server's: every new session's TimeZone, applied over what the engine kept;
// a zone the engine does not name fails the registration (the startup).
TEST_CASE("registration: the server's time zone is config.yaml's") {
    fed_stack_t stack(three_backends());
    seed(stack);
    stack.open();
    const auto zone_of_a_new_session = [&] {
        components::session::session_id_t fresh;
        auto cursor = stack.sql(fresh, "SELECT current_setting('timezone');");
        INFO((cursor->is_error() ? std::string{cursor->get_error().what} : std::string{}));
        REQUIRE(cursor->is_success());
        return rows_of(cursor);
    };
    CHECK(zone_of_a_new_session() == std::vector<std::string>{"utc"}); // the engine keeps a name in lower case
    cat::engine_calls_t calls{[&stack](const components::session::session_id_t& session, const std::string& sql) {
                                  return stack.dispatcher()->execute_sql(session, sql);
                              },
                              [&stack](const components::session::session_id_t& session,
                                       components::logical_plan::execution_plan_t plan) {
                                  return stack.dispatcher()->execute_plan(session, std::move(plan));
                              }};
    const std::vector<cat::connection_discovery_t> none;
    REQUIRE_FALSE(
        cat::register_connections(stack.resource(), calls, stack.registration_session(), none, "Europe/Berlin")
            .contains_error());
    CHECK(zone_of_a_new_session() == std::vector<std::string>{"europe/berlin"});
    // A later start with another zone overrides it.
    REQUIRE_FALSE(cat::register_connections(stack.resource(), calls, stack.registration_session(), none, "+03:00")
                      .contains_error());
    CHECK(zone_of_a_new_session() != std::vector<std::string>{"europe/berlin"});
    CHECK(cat::register_connections(stack.resource(), calls, stack.registration_session(), none, "Nowhere/Atlantis")
              .contains_error());
}
