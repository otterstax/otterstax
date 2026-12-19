// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

// GreenplumParser over the engine's parser and transformer: a name is carried on its plan node
// whole (t / s.t / d.s.t are local, c.d.s.t a connection's table; the engine resolves it in its
// catalog), flattened sub-queries travel with the statement, and the statements the pipeline
// cannot run are refused before a plan exists.

#include "otterbrix/parser/parser.hpp"

#include <catch2/catch_all.hpp>

#include <components/logical_plan/node_transaction.hpp>
#include <components/logical_plan/forward.hpp>
#include <components/logical_plan/node.hpp>
#include <components/sql/parser/extension.hpp>
#include <components/sql/parser/pg_std_list.h>
#include <core/result_wrapper.hpp>

#include <algorithm>
#include <memory_resource>
#include <string>
#include <utility>
#include <vector>

namespace {
    ParsedQueryDataPtr parse_or_die(GreenplumParser& parser, const std::string& sql) {
        auto result = parser.parse(sql);
        INFO(sql << ": " << (result.has_error() ? result.error().what.c_str() : "ok"));
        REQUIRE_FALSE(result.has_error());
        return std::move(result.value());
    }

    // Every relation the plan reads (aggregate nodes naming one), in plan order.
    void collect_reads(const components::logical_plan::node_ptr& node, std::vector<qualified_name_t>& out) {
        if (!node) {
            return;
        }
        if (node->type() == components::logical_plan::node_type::aggregate_t && !node->target().collection.t.empty()) {
            out.push_back(node->target());
        }
        for (const auto& child : node->children()) {
            collect_reads(child, out);
        }
    }

    std::vector<qualified_name_t> reads_of(const ParsedQueryDataPtr& parsed) {
        std::vector<qualified_name_t> out;
        // The sub-queries, the statement last among them.
        for (const auto& sub_query : parsed->plan->sub_queries) {
            collect_reads(sub_query, out);
        }
        return out;
    }

    const qualified_name_t* read_named(const std::vector<qualified_name_t>& reads, const std::string& table) {
        auto it = std::find_if(reads.begin(), reads.end(), [&table](const qualified_name_t& name) {
            return name.collection.t == table;
        });
        return it == reads.end() ? nullptr : &*it;
    }

    void require_name(const qualified_name_t* name,
                      const std::string& uid,
                      const std::string& database,
                      const std::string& schema,
                      const std::string& table) {
        REQUIRE(name != nullptr);
        CHECK(name->connection.t == uid);
        CHECK(name->database.t == database);
        CHECK(name->schema.t == schema);
        CHECK(name->collection.t == table);
    }
} // namespace

// ── Names on the plan ─────────────────────────────────────────────────────────

TEST_CASE("integration: a 4-part name keeps every slot on its scan") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    auto parsed = parse_or_die(
        parser,
        "SELECT * FROM mysql.bill.schema.orders o INNER JOIN pg.shop.shop.products p ON o.product_id = p.id;");
    const auto reads = reads_of(parsed);
    require_name(read_named(reads, "orders"), "mysql", "bill", "schema", "orders");
    require_name(read_named(reads, "products"), "pg", "shop", "shop", "products");
}

TEST_CASE("integration: a 3-part name reads as database.schema.table") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    // Three parts are always a local database's table.
    auto parsed = parse_or_die(parser, "SELECT id FROM sales.bill.orders;");
    require_name(read_named(reads_of(parsed), "orders"), "", "sales", "bill", "orders");
}

TEST_CASE("integration: a local name has no connection and a two-part one is schema.table") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    auto parsed = parse_or_die(parser, "SELECT c.name FROM pg.shop.shop.customers c INNER JOIN loc.warehouses w ON c.id = w.id;");
    const auto reads = reads_of(parsed);
    require_name(read_named(reads, "customers"), "pg", "shop", "shop", "customers");
    require_name(read_named(reads, "warehouses"), "", "", "loc", "warehouses");
}

TEST_CASE("integration: a derived table over a remote table stays in the plan") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    auto parsed = parse_or_die(parser,
                               "SELECT p.category, COUNT(*) FROM ("
                               "SELECT product_id FROM mysql.bill.schema.orders WHERE ts >= '2026-04-18'"
                               ") o INNER JOIN pg.shop.shop.products p ON p.id = o.product_id "
                               "GROUP BY p.category;");
    const auto reads = reads_of(parsed);
    require_name(read_named(reads, "orders"), "mysql", "bill", "schema", "orders");
    require_name(read_named(reads, "products"), "pg", "shop", "shop", "products");
    CHECK(parsed->sql.find("2026-04-18") != std::string::npos);
}

TEST_CASE("integration: the parsed statement carries its text") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);
    const std::string sql = "SELECT id FROM demo_warehouses;";
    auto parsed = parse_or_die(parser, sql);
    CHECK(parsed->sql == sql);
}

TEST_CASE("integration: DROP DATABASE rejects an alias qualifier") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    // The engine grammar spells the target as `database_name: ColId` — a single
    // identifier — so an alias-qualified DROP DATABASE cannot parse.
    auto result = parser.parse("DROP DATABASE conn1.db1;");
    REQUIRE(result.has_error());
    REQUIRE_FALSE(parser.parse("DROP DATABASE db1;").has_error());
}

TEST_CASE("integration: DROP of several objects in one statement is rejected") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    // The transformer lowers only the first object; accepting the list would
    // silently leave the rest in place.
    auto result = parser.parse("DROP TABLE a, b;");
    REQUIRE(result.has_error());
    REQUIRE(result.error().type == core::error_code_t::unimplemented_yet);
}

TEST_CASE("integration: CREATE TABLE AS SELECT over a remote table is refused") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);
    auto result = parser.parse("CREATE TABLE t AS SELECT * FROM mysql.public.t;");
    REQUIRE(result.has_error());
    CHECK(std::string{result.error().what.c_str()}.find("CREATE TABLE AS") != std::string::npos);
}

// ── One statement per parse() ─────────────────────────────────────────────────

TEST_CASE("integration: several statements in one query are rejected") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    // parse() builds exactly one plan; a trailing statement must fail loudly
    // rather than vanish.
    auto result = parser.parse("SELECT 1; DELETE FROM orders WHERE id = 1;");
    REQUIRE(result.has_error());
    REQUIRE(result.error().type == core::error_code_t::unimplemented_yet);
}

// ── EXPLAIN ───────────────────────────────────────────────────────────────────
// The transformer lowers EXPLAIN to the inner statement's plan and stamps the
// explain mode on it: the mode is all that keeps the inner statement from
// running, so every accepted form must carry it.

TEST_CASE("integration: EXPLAIN is the plan of its statement, marked as explained") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    for (const char* sql : {"EXPLAIN SELECT id FROM orders;",
                            "EXPLAIN DELETE FROM orders WHERE id = 1;",
                            "EXPLAIN UPDATE orders SET id = 2 WHERE id = 1;",
                            "EXPLAIN INSERT INTO orders VALUES (1);",
                            "EXPLAIN SELECT id FROM orders WHERE id = $1;",
                            "EXPLAIN VERBOSE SELECT id FROM orders;",
                            "EXPLAIN (ANALYZE false) DELETE FROM orders WHERE id = 1;"}) {
        INFO(sql);
        auto result = parser.parse(sql);
        REQUIRE_FALSE(result.has_error());
        CHECK(result.value()->tag == T_ExplainStmt);
        CHECK(result.value()->plan->explain == components::logical_plan::explain_type::plan);
    }
}

TEST_CASE("integration: EXPLAIN ANALYZE, an unknown option and a statement without a plan are refused") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    for (const char* sql : {"EXPLAIN ANALYZE SELECT id FROM orders;",
                            "EXPLAIN (ANALYZE) DELETE FROM orders WHERE id = 1;",
                            "EXPLAIN ANALYZE DELETE FROM orders WHERE id = $1;",
                            "EXPLAIN (FORMAT JSON) SELECT id FROM orders;"}) {
        INFO(sql);
        auto result = parser.parse(sql);
        REQUIRE(result.has_error());
        CHECK(result.error().type == core::error_code_t::unimplemented_yet);
    }
    CHECK(parser.parse("EXPLAIN CREATE TABLE t (id bigint);").has_error());
}

// ── Transaction control ───────────────────────────────────────────────────────

TEST_CASE("integration: SAVEPOINT / ROLLBACK TO / RELEASE parse into transaction nodes") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    using components::logical_plan::transaction_op;
    const auto [sql, op] = GENERATE(table<std::string, transaction_op>({
        {"SAVEPOINT sp1;", transaction_op::savepoint},
        {"ROLLBACK TO SAVEPOINT sp1;", transaction_op::rollback_to_savepoint},
        {"ROLLBACK TO sp1;", transaction_op::rollback_to_savepoint},
        {"RELEASE SAVEPOINT sp1;", transaction_op::release_savepoint},
        {"RELEASE sp1;", transaction_op::release_savepoint},
    }));
    CAPTURE(sql);
    auto result = parser.parse(sql);
    INFO("error: " << result.error().what.c_str());
    REQUIRE_FALSE(result.has_error());
    const auto& root = plan_root(*result.value()->plan);
    REQUIRE(root->type() == components::logical_plan::node_type::transaction_t);
    CHECK(static_cast<const components::logical_plan::node_transaction_t&>(*root).op() == op);
}

TEST_CASE("integration: BEGIN / COMMIT / ROLLBACK parse") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    // Control for the refusal above: plain transaction control is lowered.
    const std::string sql = GENERATE(Catch::Generators::as<std::string>{}, "BEGIN;", "COMMIT;", "ROLLBACK;");
    CAPTURE(sql);
    auto result = parser.parse(sql);
    INFO("error: " << result.error().what.c_str());
    REQUIRE_FALSE(result.has_error());
}

// ── Flattened sub-queries travel with the statement ───────────────────────────

TEST_CASE("integration: IN sub-query over local tables is carried with the statement") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);
    auto parsed = parse_or_die(parser, "SELECT * FROM sq.t WHERE id IN (SELECT id FROM sq.u);");
    const auto& statement = *parsed->plan;
    // The sub-query, then the statement.
    REQUIRE(statement.sub_queries.size() == 2);
    REQUIRE(statement.sub_query_results.size() == 1);
    CHECK(statement.sub_queries.front()->target().collection.t == "u");
    CHECK(plan_root(statement)->target().collection.t == "t");
}

TEST_CASE("integration: a statement without a sub-query carries none") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);
    auto parsed = parse_or_die(parser, "SELECT * FROM sq.t WHERE id IN (1, 2);");
    CHECK(parsed->plan->sub_queries.size() == 1);
    CHECK(parsed->plan->sub_query_results.empty());
}

// A sub-query over a remote table is an ordinary sub-query now: the engine runs it, resolving the
// remote name through the federation.
TEST_CASE("integration: a sub-query next to a remote table is carried with the statement") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);
    for (const char* sql : {"SELECT * FROM mysql.db.sch.t WHERE id IN (SELECT id FROM sq.u);",
                            "SELECT * FROM sq.t WHERE id IN (SELECT id FROM mysql.db.sch.u);",
                            "SELECT * FROM sq.t WHERE EXISTS (SELECT id FROM mysql.db.sch.u);",
                            "SELECT * FROM sq.t WHERE id = (SELECT max(id) FROM mysql.db.sch.u);"}) {
        auto parsed = parse_or_die(parser, sql);
        INFO(sql);
        CHECK(parsed->plan->sub_queries.size() > 1);
        const auto reads = reads_of(parsed);
        CHECK(std::any_of(reads.begin(), reads.end(), [](const qualified_name_t& name) {
            return name.connection.t == "mysql";
        }));
    }
}

// A four-part DML target is the connection's table: the plan names it whole,
// connection slot included (the engine resolves and writes it).
TEST_CASE("integration: a four-part DML target keeps its connection") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    GreenplumParser parser(&arena);

    auto updated = parse_or_die(parser, "UPDATE mysql.bill.schema.orders SET a = 1 WHERE id = 2;");
    require_name(&plan_root(*updated->plan)->target(), "mysql", "bill", "schema", "orders");
    auto inserted = parse_or_die(parser, "INSERT INTO pg.shop.public.items (id) VALUES (1);");
    require_name(&plan_root(*inserted->plan)->target(), "pg", "shop", "public", "items");
    auto deleted = parse_or_die(parser, "DELETE FROM ch.ev.schema.events WHERE id = 1;");
    require_name(&plan_root(*deleted->plan)->target(), "ch", "ev", "schema", "events");
}
