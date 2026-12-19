// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax
//
// EXPLAIN through the query session over fake MySQL and PostgreSQL servers (fake_servers.hpp): the plan
// otterbrix makes, each operation marked with who computes it, under each statement a backend would be
// sent that statement, the columns expected of it and the backend's own plan. The backends are asked to
// EXPLAIN exactly the statements the query itself sends, and run none of them.

#include "fake_servers.hpp"
#include "session_stack.hpp"

#include <catch2/catch_all.hpp>

#include <algorithm>
#include <string>
#include <vector>

using namespace otterstax::test;
using components::types::logical_type;
using fakebackend::column;
using code = core::error_code_t;

namespace {
    using lines_t = std::vector<std::string>;

    bool seed(fake_servers_t& servers) {
        const std::vector<components::types::complex_logical_type> columns{column("id", logical_type::BIGINT),
                                                                           column("customer", logical_type::TEXT),
                                                                           column("amount", logical_type::BIGINT)};
        const std::vector<fakebackend::row_t> rows{{std::int64_t{1}, std::string{"ann"}, std::int64_t{10}}};
        servers.add("pg", backend_type_t::PostgreSQL).add_table({"shop", "public", "orders", columns, rows});
        servers.add("my", backend_type_t::MySQL)
            .add_table({"shop",
                        "public",
                        "items",
                        {column("id", logical_type::BIGINT), column("label", logical_type::TEXT)},
                        {{std::int64_t{1}, std::string{"x"}}}});
        return true;
    }

    stack_options_t fake_options() {
        stack_options_t options;
        options.connectors = fake_servers_t::connectors();
        options.connections.postgresql.push_back(
            config::PgConnectionDesc{.alias = "pg", .host = "fake", .database = "shop", .schema = "public"});
        options.connections.mysql.push_back(
            config::MysqlConnectionDesc{.alias = "my", .host = "fake", .database = "shop"});
        return options;
    }

    class explain_t {
    public:
        explicit explain_t(const std::string& name)
            : seeded_(seed(servers_))
            , owner_(unique_test_dir(name), fake_options()) {
            ok("CREATE DATABASE loc;");
            ok("CREATE TABLE loc.cust (name string, city string);");
            ok("INSERT INTO loc.cust (name, city) VALUES ('ann', 'rome');");
            servers_.forget_sent();
        }
        core::result_wrapper_t<session_payload> run(const std::string& sql) {
            return run_session_sql_payload(owner_.stack(), id_++, sql);
        }
        session_payload ok(const std::string& sql) {
            auto r = run(sql);
            INFO(sql << " -> " << (r.has_error() ? r.error().what.c_str() : "ok"));
            REQUIRE_FALSE(r.has_error());
            return std::move(r.value());
        }
        core::error_t refused(const std::string& sql) {
            auto r = run(sql);
            INFO(sql);
            REQUIRE(r.has_error());
            return r.error();
        }
        lines_t explain(const std::string& sql) {
            auto payload = ok("EXPLAIN " + sql);
            lines_t out;
            REQUIRE(payload.column_count() == 1);
            for (const auto& chunk : payload.chunks) {
                CHECK(chunk.data[0].type().alias() == "QUERY PLAN");
                for (std::uint64_t r = 0; r < chunk.size(); ++r) {
                    out.emplace_back(chunk.data[0].get_value<std::string_view>(r));
                }
            }
            return out;
        }
        // The lines of the log of `alias` marked `mark`, without the mark.
        lines_t logged(const std::string& alias, const std::string& mark) {
            lines_t out;
            for (const auto& line : servers_.server(alias).log()) {
                if (line.rfind(mark, 0) == 0) {
                    out.push_back(line.substr(mark.size()));
                }
            }
            std::sort(out.begin(), out.end());
            return out;
        }
        fake_servers_t& servers() { return servers_; }
        session_stack stack() const { return owner_.stack(); }
        session_hash_t next_id() { return id_++; }

    private:
        fake_servers_t servers_;
        bool seeded_;
        session_stack_owner owner_;
        session_hash_t id_{1};
    };

    std::string text_of(const lines_t& lines) {
        std::string out;
        for (const auto& line : lines) {
            out += line + "\n";
        }
        return out;
    }
    std::size_t count_of(const lines_t& lines, const std::string& text) {
        return static_cast<std::size_t>(std::count_if(lines.begin(), lines.end(), [&](const auto& line) {
            return line.find(text) != std::string::npos;
        }));
    }
    // The statements an EXPLAIN shows as sent.
    lines_t shown(const lines_t& lines) {
        lines_t out;
        const std::string mark = "Remote SQL: ";
        for (const auto& line : lines) {
            if (const auto at = line.find(mark); at != std::string::npos) {
                out.push_back(line.substr(at + mark.size()));
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    }
    lines_t both(lines_t a, const lines_t& b) {
        a.insert(a.end(), b.begin(), b.end());
        std::sort(a.begin(), a.end());
        return a;
    }
} // namespace

TEST_CASE("explain: the statements shown are those the query sends, and only explained") {
    explain_t t("explain_exact");
    for (const std::string sql :
         {"SELECT id, customer FROM pg.public.orders WHERE amount > 5;",
          "SELECT customer, sum(amount) FROM pg.public.orders GROUP BY customer ORDER BY customer LIMIT 3;",
          "SELECT o.id, i.label FROM pg.public.orders o JOIN my.shop.items i ON o.id = i.id WHERE o.amount > 5;",
          "SELECT o.id, c.city FROM pg.public.orders o JOIN loc.cust c ON o.customer = c.name;",
          "SELECT id, customer || '!' FROM pg.public.orders;",
          "SELECT id FROM pg.public.orders WHERE amount > 5 AND customer || '!' = 'ann!';",
          "SELECT a.customer || b.customer FROM pg.public.orders a JOIN pg.public.orders b ON a.id = b.amount;",
          "SELECT id FROM pg.public.orders UNION ALL SELECT id FROM my.shop.items;",
          "SELECT customer || '!' FROM pg.public.orders LIMIT 2 OFFSET 1;",
          "SELECT customer || '!' FROM pg.public.orders WHERE customer || '!' = 'ann!' LIMIT 2;",
          "SELECT DISTINCT customer || '!' FROM pg.public.orders LIMIT 2;",
          "SELECT customer || '!' AS c FROM pg.public.orders ORDER BY c LIMIT 2;",
          "WITH c AS (SELECT id FROM pg.public.orders) SELECT c.id, i.label FROM c JOIN my.shop.items i "
          "ON i.id = c.id ORDER BY 1 LIMIT 4;",
          "SELECT name FROM loc.cust;"}) {
        INFO(sql);
        t.servers().forget_sent();
        const auto plan = t.explain(sql);
        INFO(text_of(plan));
        const auto asked = both(t.logged("pg", "explain "), t.logged("my", "explain "));
        CHECK(both(t.servers().sent("pg"), t.servers().sent("my")).empty());
        t.servers().forget_sent();
        static_cast<void>(t.run(sql));
        const auto sent = both(t.servers().sent("pg"), t.servers().sent("my"));
        CHECK(asked == sent);
        CHECK(shown(plan) == sent);
        CHECK(count_of(plan, "\x01") == 0);
        CHECK(plan.front().rfind("Result: ", 0) == 0);
        CHECK(count_of(plan, "Expected: ") == sent.size());
        CHECK(count_of(plan, "Remote plan:") == sent.size());
    }
}

TEST_CASE("explain: each operation says who computes it") {
    explain_t t("explain_text");
    CHECK(text_of(t.explain("SELECT o.id, i.label || '!' FROM pg.public.orders o JOIN my.shop.items i ON o.id = i.id "
                            "WHERE o.amount > 5 LIMIT 3;")) ==
          R"(Result: id BIGINT, textcat TEXT
Limit  [OtterStax]
  ->  Project  [OtterStax]
        ->  Hash Join  [OtterStax]
              ->  Remote Query on pg  [pushed down to pg (PostgreSQL)]
                    Remote SQL: SELECT "id", "amount" FROM "public"."orders" WHERE "amount" > 5;
                    Expected: id BIGINT, amount BIGINT
                    Remote plan:
                      Fake Scan  (rows=1)
                        Filter: fake
              ->  Remote Query on my  [pushed down to my (MySQL)]
                    Remote SQL: SELECT `id`, `label` FROM `shop`.`items`;
                    Expected: id BIGINT, label TEXT
                    Remote plan:
                      id=1 table=fake rows=3
)");
    CHECK(text_of(t.explain("SELECT unistr(label) FROM my.shop.items;")) ==
          R"(Result: unistr TEXT
Project  [OtterStax]
  ->  Foreign Scan on my.shop.items  [table read from my (MySQL)]
        Remote SQL: SELECT `label` FROM `shop`.`items`;
        Expected: label TEXT
        Remote plan:
          id=1 table=fake rows=3
)");
}

TEST_CASE("explain: a sub-query is a plan of its own, its unknown result said to be NULL") {
    explain_t t("explain_sub_query");
    const auto plan = t.explain("SELECT id FROM pg.public.orders WHERE id IN (SELECT id FROM my.shop.items);");
    INFO(text_of(plan));
    CHECK(shown(plan) ==
          lines_t{R"(SELECT "id" FROM "public"."orders" WHERE "id" IN (NULL);)", "SELECT `id` FROM `shop`.`items`;"});
    CHECK(count_of(plan, "InitPlan 1 (returns $0): its result is NULL in the statements above") == 1);
    CHECK(t.servers().sent("pg").empty());
    CHECK(t.servers().sent("my").empty());
}

TEST_CASE("explain: a write is planned and not made") {
    explain_t t("explain_writes");
    for (const std::string sql : {"UPDATE pg.public.orders SET amount = 5 WHERE id = 1;",
                                  "UPDATE pg.public.orders SET amount = 5 WHERE id = 1 RETURNING id;",
                                  "DELETE FROM my.shop.items WHERE id = 1;"}) {
        INFO(sql);
        t.servers().forget_sent();
        const auto plan = t.explain(sql);
        INFO(text_of(plan));
        CHECK(t.servers().server("pg").changes().empty());
        CHECK(t.servers().server("my").changes().empty());
        const auto asked = both(t.logged("pg", "explain "), t.logged("my", "explain "));
        CHECK(asked.size() == 1);
        CHECK(shown(plan) == asked);
        t.servers().forget_sent();
        static_cast<void>(t.run(sql));
        CHECK(asked == both(t.servers().sent("pg"), t.servers().sent("my")));
        const bool returning = sql.find("RETURNING") != std::string::npos;
        CHECK(plan.front() == (returning ? "Result: id BIGINT" : "Result: the number of rows changed"));
        CHECK(count_of(plan,
                       returning ? "Expected: id BIGINT, customer TEXT, amount BIGINT"
                                 : "Expected: the number of rows changed") == 1);
    }
    // One the backend cannot run is the refusal of the statement itself.
    const std::string refused = "UPDATE pg.public.orders SET customer = unistr(customer) WHERE id = 1;";
    CHECK(std::string{t.refused("EXPLAIN " + refused).what} == std::string{t.refused(refused).what});
}

TEST_CASE("explain: a backend that refuses to explain fails the EXPLAIN with its error") {
    explain_t t("explain_refused");
    const std::string join = "SELECT o.id, i.label FROM pg.public.orders o JOIN my.shop.items i ON o.id = i.id;";
    t.servers().server("my").fail_statements("EXPLAIN", code::division_by_zero, "no plan today");
    const auto error = t.refused("EXPLAIN " + join);
    CHECK(error.type == code::division_by_zero);
    CHECK(std::string{error.what}.find("no plan today") != std::string::npos);
    // Nothing of it is left: the query runs, the other connection still explains.
    CHECK(t.ok(join).column_count() == 2);
    CHECK(shown(t.explain("SELECT id FROM pg.public.orders;")).size() == 1);
}

TEST_CASE("explain: inside a block the backend explains in its transaction") {
    explain_t t("explain_block");
    t.ok("BEGIN;");
    t.ok("UPDATE pg.public.orders SET amount = 5 WHERE id = 1;");
    t.servers().forget_sent();
    static_cast<void>(t.explain("SELECT id FROM pg.public.orders;"));
    CHECK(t.logged("pg", "explain ") == lines_t{R"(SELECT "id" FROM "public"."orders"; @txn)"});
    t.ok("COMMIT;");
    CHECK(t.servers().server("pg").changes() == lines_t{"commit"});

    // Refused by PostgreSQL, the backend's transaction is broken, and the block with it.
    t.servers().server("pg").fail_statements("EXPLAIN", code::division_by_zero);
    t.ok("BEGIN;");
    CHECK(t.refused("EXPLAIN SELECT id FROM pg.public.orders;").type == code::division_by_zero);
    static_cast<void>(t.refused("SELECT id FROM pg.public.orders;"));
    t.ok("ROLLBACK;");
    CHECK(t.ok("SELECT id FROM pg.public.orders;").column_count() == 1);
}

TEST_CASE("explain: prepared, it shows the bound values") {
    explain_t t("explain_prepared");
    const auto id = t.next_id();
    auto prepared = prepare_session_sql(t.stack(), id, "EXPLAIN SELECT id FROM pg.public.orders WHERE amount > $1;");
    INFO(prepared.error().what.c_str());
    REQUIRE_FALSE(prepared.has_error());
    CHECK(prepared.value().parameter_count == 1);
    REQUIRE(prepared.value().schema.type() == logical_type::STRUCT);
    REQUIRE(prepared.value().schema.child_types().size() == 1);
    CHECK(prepared.value().schema.child_types()[0].alias() == "QUERY PLAN");
    CHECK(t.logged("pg", "explain ").empty());
    for (const std::int64_t bound : {7, 8}) {
        t.servers().forget_sent();
        std::pmr::vector<components::vector::vector_t> parameters(t.stack().resource);
        auto& value = parameters.emplace_back(t.stack().resource, logical_type::BIGINT, 1);
        value.set_value(0, bound);
        auto answered = execute_session_prepared(t.stack(), id, std::move(parameters));
        INFO(answered.error().what.c_str());
        REQUIRE_FALSE(answered.has_error());
        CHECK(t.logged("pg", "explain ") ==
              lines_t{R"(SELECT "id" FROM "public"."orders" WHERE "amount" > )" + std::to_string(bound) + ";"});
    }
}

TEST_CASE("explain: an INSERT shows the statement its rows are sent in") {
    explain_t t("explain_insert");
    CHECK(text_of(t.explain("INSERT INTO pg.public.orders VALUES (9, 'x', 1);")) ==
          R"(Result: the number of rows changed
Foreign Insert on pg.public.orders  [rows computed by OtterStax, written to pg (PostgreSQL)]
  Remote SQL: INSERT INTO "public"."orders" ("id", "customer", "amount") VALUES (...), ...;
  Values: id BIGINT, customer TEXT, amount BIGINT; at most 1000 rows in a statement
  Expected: the number of rows inserted
  Remote plan: not asked for, the backend only stores the rows
  ->  Values Scan  [OtterStax]
)");
    for (const std::string sql :
         {"INSERT INTO pg.public.orders VALUES (9, 'x', 1);",
          "INSERT INTO pg.public.orders (amount, id) VALUES (1, 9);",
          "INSERT INTO pg.public.orders (id, customer) VALUES (9, DEFAULT), (10, DEFAULT);",
          "INSERT INTO pg.public.orders (id, customer) VALUES (9, DEFAULT), (10, 'x');",
          "INSERT INTO pg.public.orders (id, amount) VALUES (9, 1) RETURNING id;",
          "INSERT INTO my.shop.items (label, id) VALUES ('(a), b', 1);",
          "INSERT INTO my.shop.items (id, label) SELECT amount, customer FROM pg.public.orders;"}) {
        INFO(sql);
        t.servers().forget_sent();
        const auto plan = t.explain(sql);
        INFO(text_of(plan));
        CHECK(t.servers().sent("pg").empty());
        CHECK(t.servers().sent("my").empty());
        CHECK(count_of(plan, "Expected: ") == shown(plan).size());
        static_cast<void>(t.run(sql));
        lines_t sent;
        for (auto statement : both(t.servers().sent("pg"), t.servers().sent("my"))) {
            if (const auto values = statement.find("VALUES "); values != std::string::npos) {
                const auto returning = statement.rfind(" RETURNING ");
                const auto end = returning == std::string::npos ? statement.size() - 1 : returning;
                statement.replace(values, end - values, "VALUES (...), ...");
            }
            sent.push_back(statement);
        }
        std::sort(sent.begin(), sent.end());
        CHECK(shown(plan) == sent);
    }
}
