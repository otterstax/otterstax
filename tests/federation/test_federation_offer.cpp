// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

// storage_offer: the SQL each dialect is sent for what the backend takes of a block — a SELECT block
// whole, a JOIN of one connection as one statement, a WHERE with a residual left to otterbrix, an
// UPDATE / DELETE as one statement — and the refusals: an UPDATE / DELETE the backend cannot run whole,
// RETURNING outside PostgreSQL.

#include "federation_fixture.hpp"

using namespace fedtest;

namespace {
    struct dialect_t {
        std::string connection;
        backend_type_t kind;
        std::string database;
        std::string schema;
        std::string quote;
    };

    const std::vector<dialect_t>& dialects() {
        static const std::vector<dialect_t> all{{"pg", backend_type_t::PostgreSQL, "shop", "public", "\""},
                                                {"my", backend_type_t::MySQL, "shop", "", "`"},
                                                {"ch", backend_type_t::ClickHouse, "shop", "", "`"}};
        return all;
    }

    std::unique_ptr<fed_stack_t> make_stack() {
        std::vector<connection_spec_t> specs;
        for (const auto& d : dialects()) {
            specs.push_back({d.connection, d.kind, d.database, d.schema});
        }
        auto owned = std::make_unique<fed_stack_t>(std::move(specs));
        auto& stack = *owned;
        for (const auto& d : dialects()) {
            const std::string schema = d.kind == backend_type_t::PostgreSQL ? "public" : "";
            stack.backend(d.connection)
                .add_table({"shop",
                            schema,
                            "orders",
                            {column("id", logical_type::BIGINT),
                             column("amount", logical_type::BIGINT),
                             column("note", logical_type::TEXT)},
                            {{std::int64_t{1}, std::int64_t{5}, std::string{"a"}},
                             {std::int64_t{2}, std::int64_t{50}, std::string{"b"}},
                             {std::int64_t{3}, std::int64_t{500}, std::string{"c"}}}});
            stack.backend(d.connection)
                .add_table({"shop",
                            schema,
                            "items",
                            {column("order_id", logical_type::BIGINT), column("qty", logical_type::BIGINT)},
                            {{std::int64_t{2}, std::int64_t{7}}}});
        }
        return owned;
    }

    std::string table_of(const dialect_t& d, const std::string& name) {
        const std::string& ns = d.kind == backend_type_t::PostgreSQL ? d.schema : d.database;
        return d.connection + "." + ns + "." + name;
    }

    std::string last_read(fed_stack_t& stack, const dialect_t& d) {
        const auto reads = starting_with(stack.backend(d.connection).log(), "scan ");
        return reads.empty() ? std::string{} : reads.back();
    }
} // namespace

TEST_CASE("offer: a SELECT block of one table is one statement of each dialect") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        // The fake answers the columns the SELECT list names; the block's own answer is checked by
        // its text.
        stack.backend(d.connection)
            .on_scan([](const std::string& sql,
                        std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                if (sql.find("WHERE") == std::string::npos) {
                    return std::nullopt;
                }
                return chunk_of(resource, {column("id", logical_type::BIGINT)}, {{std::int64_t{2}}, {std::int64_t{3}}});
            });
        auto cursor = stack.ok("SELECT id FROM " + table_of(d, "orders") + " WHERE amount > 10 ORDER BY id LIMIT 5;");
        CHECK(rows_of(cursor) == std::vector<std::string>{"2", "3"});
        const auto sql = last_read(stack, d);
        INFO(sql);
        CHECK(sql.find("WHERE") != std::string::npos);
        CHECK(sql.find(d.quote + "amount" + d.quote) != std::string::npos);
        CHECK(sql.find("> 10") != std::string::npos);
        CHECK(sql.find("ORDER BY") != std::string::npos);
        CHECK(sql.find("LIMIT 5") != std::string::npos);
    }
}

TEST_CASE("offer: a GROUP BY block is one statement and its answer is held to otterbrix's types") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        stack.backend(d.connection)
            .on_scan([](const std::string& sql,
                        std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                if (sql.find("GROUP BY") == std::string::npos) {
                    return std::nullopt;
                }
                // A backend answering the sum as text (MySQL's DECIMAL of an integer SUM).
                return chunk_of(resource,
                                {column("note", logical_type::TEXT), column("s", logical_type::TEXT)},
                                {{std::string{"a"}, std::string{"5"}}});
            });
        auto cursor = stack.ok("SELECT note, sum(amount) AS s FROM " + table_of(d, "orders") + " GROUP BY note;");
        CHECK(rows_of(cursor) == std::vector<std::string>{"a|5"});
        CHECK(last_read(stack, d).find("GROUP BY") != std::string::npos);
    }
}

TEST_CASE("offer: an aggregate FILTER is the backend's") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        stack.backend(d.connection)
            .on_scan([](const std::string& sql,
                        std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                if (sql.find("COUNT(") == std::string::npos) {
                    return std::nullopt;
                }
                return chunk_of(resource, {column("n", logical_type::BIGINT)}, {{std::int64_t{2}}});
            });
        auto cursor =
            stack.ok("SELECT count(*) FILTER (WHERE amount > 10) AS n FROM " + table_of(d, "orders") + ";");
        CHECK(rows_of(cursor) == std::vector<std::string>{"2"});
        const auto sql = last_read(stack, d);
        INFO(sql);
        CHECK(sql.find("> 10") != std::string::npos);
        CHECK((sql.find("COUNT(*) FILTER (WHERE ") != std::string::npos) == (d.kind == backend_type_t::PostgreSQL));
        CHECK((sql.find("COUNT(CASE WHEN ") != std::string::npos) == (d.kind != backend_type_t::PostgreSQL));
    }
}

TEST_CASE("offer: a JOIN of two tables of one connection is one statement") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        stack.backend(d.connection)
            .on_scan([](const std::string& sql,
                        std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                if (sql.find("JOIN") == std::string::npos) {
                    return std::nullopt;
                }
                return chunk_of(resource,
                                {column("id", logical_type::BIGINT), column("qty", logical_type::BIGINT)},
                                {{std::int64_t{2}, std::int64_t{7}}});
            });
        auto cursor = stack.ok("SELECT o.id, i.qty FROM " + table_of(d, "orders") + " o JOIN " + table_of(d, "items") +
                               " i ON o.id = i.order_id;");
        CHECK(rows_of(cursor) == std::vector<std::string>{"2|7"});
        const auto sql = last_read(stack, d);
        INFO(sql);
        CHECK(sql.find("JOIN") != std::string::npos);
        CHECK(starting_with(stack.backend(d.connection).log(), "scan ").size() >= 1);
    }
}

// otterbrix's one window function. The dialects write no window, so the block stays with otterbrix and
// only the table's read goes to the backend: a filter or a LIMIT over the number must not travel with it.
TEST_CASE("offer: row_number() over a connection's table is otterbrix's, the read under it the backend's") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        const auto table = table_of(d, "orders");
        auto numbered =
            stack.ok("SELECT id, row_number() OVER (ORDER BY amount DESC) AS rn FROM " + table + " ORDER BY id;");
        CHECK(rows_of(numbered) == std::vector<std::string>{"1|3", "2|2", "3|1"});
        auto top = stack.ok("SELECT id FROM (SELECT id, row_number() OVER (ORDER BY amount DESC) AS rn FROM " + table +
                            ") s WHERE rn = 1;");
        CHECK(rows_of(top) == std::vector<std::string>{"3"});
        const auto reads = starting_with(stack.backend(d.connection).log(), "scan ");
        REQUIRE_FALSE(reads.empty());
        for (const auto& sql : reads) {
            INFO(sql);
            CHECK(sql.find("row_number") == std::string::npos);
            CHECK(sql.find("WHERE") == std::string::npos);
            CHECK(sql.find("LIMIT") == std::string::npos);
        }
    }
}

TEST_CASE("offer: a WHERE conjunct the dialect cannot say stays with otterbrix") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    const auto& d = dialects()[1]; // MySQL
    auto cursor =
        stack.ok("SELECT id FROM " + table_of(d, "orders") + " WHERE amount > 10 AND cbrt(amount) > 3 ORDER BY id;");
    CHECK(rows_of(cursor) == std::vector<std::string>{"2", "3"});
    const auto sql = last_read(stack, d);
    INFO(sql);
    CHECK(sql.find("> 10") != std::string::npos);
    CHECK(sql.find("cbrt") == std::string::npos);
}

TEST_CASE("offer: an UPDATE or DELETE of one table is one statement of the backend") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        stack.backend(d.connection).clear();
        auto updated = stack.ok("UPDATE " + table_of(d, "orders") + " SET note = 'z' WHERE id = 2;");
        CHECK(updated->affected_rows() == 1);
        auto deleted = stack.ok("DELETE FROM " + table_of(d, "orders") + " WHERE amount > 100;");
        CHECK(deleted->affected_rows() == 1);
        const auto writes = starting_with(stack.backend(d.connection).log(), "write ");
        REQUIRE(writes.size() == 2);
        INFO(writes[0] << " / " << writes[1]);
        if (d.kind == backend_type_t::ClickHouse) {
            CHECK(writes[0].find("ALTER TABLE") != std::string::npos);
        } else {
            CHECK(writes[0].find("UPDATE") != std::string::npos);
        }
        CHECK(writes[1].find("DELETE") != std::string::npos);
    }
}

TEST_CASE("offer: an UPDATE the backend cannot run whole is refused") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    stack.ok("CREATE TABLE main.public.l (a BIGINT, t TEXT);");
    stack.ok("INSERT INTO main.public.l VALUES (2, 'x');");
    for (const auto& d : dialects()) {
        INFO(d.connection);
        stack.backend(d.connection).clear();
        auto refused =
            stack.refused("UPDATE " + table_of(d, "orders") + " SET note = l.t FROM main.public.l l WHERE id = l.a;");
        CHECK(refused.type == core::error_code_t::unimplemented_yet);
        CHECK(starting_with(stack.backend(d.connection).log(), "write ").empty());
    }
}

// RETURNING is sent to PostgreSQL and to MySQL, whose server says what it has: MariaDB answers INSERT / DELETE ...
// RETURNING rows, MySQL and a MariaDB UPDATE refuse it themselves. ClickHouse's writes are mutations: refused here.
TEST_CASE("offer: RETURNING is the backend's to answer") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    const auto& my = dialects()[1];
    stack.backend(my.connection)
        .on_scan([](const std::string& sql,
                    std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
            if (sql.find("RETURNING") == std::string::npos) {
                return std::nullopt;
            }
            return chunk_of(resource,
                            {column("id", logical_type::BIGINT),
                             column("amount", logical_type::BIGINT),
                             column("note", logical_type::TEXT)},
                            {{std::int64_t{9}, std::int64_t{9}, std::string{"n"}}});
        });
    auto inserted = stack.ok("INSERT INTO " + table_of(my, "orders") + " VALUES (9, 9, 'n') RETURNING id, note;");
    CHECK(rows_of(inserted) == std::vector<std::string>{"9|n"});
    const auto sent = starting_with(stack.backend(my.connection).log(), "scan ");
    REQUIRE_FALSE(sent.empty());
    INFO(sent.back());
    CHECK(sent.back().find("INSERT INTO `shop`.`orders`") != std::string::npos);
    CHECK(sent.back().find(" RETURNING `id`, `amount`, `note`") != std::string::npos);
    // A refusal is the server's: the fake refuses what the test tells it to, as MySQL refuses RETURNING.
    stack.backend(my.connection).fail_statements("UPDATE", core::error_code_t::sql_parse_error);
    const auto update =
        stack.refused("UPDATE " + table_of(my, "orders") + " SET note = 'z' WHERE id = 2 RETURNING id;");
    INFO(std::string{update.what});
    CHECK(update.type == core::error_code_t::sql_parse_error);
    const auto& ch = dialects()[2];
    CHECK(stack.refused("INSERT INTO " + table_of(ch, "orders") + " VALUES (9, 9, 'n') RETURNING id;").type ==
          core::error_code_t::unimplemented_yet);
    const auto& pg = dialects()[0];
    stack.backend(pg.connection)
        .on_scan([](const std::string& sql,
                    std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
            if (sql.find("RETURNING") == std::string::npos) {
                return std::nullopt;
            }
            return chunk_of(resource,
                            {column("id", logical_type::BIGINT),
                             column("amount", logical_type::BIGINT),
                             column("note", logical_type::TEXT)},
                            {{std::int64_t{2}, std::int64_t{50}, std::string{"z"}}});
        });
    auto returned = stack.ok("UPDATE " + table_of(pg, "orders") + " SET note = 'z' WHERE id = 2 RETURNING id, note;");
    CHECK(rows_of(returned) == std::vector<std::string>{"2|z"});
}

// The demo's `c.tier = 'gold'::tier_t`: a PostgreSQL ENUM column (pg_enum: the engine's ENUM of the
// same labels) compared with a value cast to the engine's ENUM type. The block is one statement, the
// value its label as a string literal, which PostgreSQL reads as a value of the column's type; before,
// the offer's probe took the block (the value a `?`) and its run failed "unsupported value type".
TEST_CASE("offer: a value of an ENUM type is pushed as its label") {
    auto owned = std::make_unique<fed_stack_t>(
        std::vector<connection_spec_t>{{"pg", backend_type_t::PostgreSQL, "shop", "public"}});
    auto& stack = *owned;
    auto mood = complex_logical_type::create_enum("mood", {{"a", 0}, {"b", 1}, {"c", 2}}, "m");
    stack.backend("pg").add_table({"shop", "public", "moods", {column("id", logical_type::BIGINT), mood}, {}});
    stack.open();
    stack.ok("CREATE TYPE mood AS ENUM ('a', 'b', 'c');");
    stack.backend("pg").on_scan(
        [](const std::string& sql,
           std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
            if (sql.find("WHERE") == std::string::npos) {
                return std::nullopt;
            }
            return chunk_of(resource, {column("id", logical_type::BIGINT)}, {{std::int64_t{2}}});
        });
    auto cursor = stack.ok("SELECT id FROM pg.public.moods WHERE m = 'b'::mood;");
    CHECK(rows_of(cursor) == std::vector<std::string>{"2"});
    const auto reads = starting_with(stack.backend("pg").log(), "scan ");
    REQUIRE_FALSE(reads.empty());
    INFO(reads.back());
    CHECK(reads.back().find("\"m\" = 'b'") != std::string::npos);
}

// otterbrix casts an UPDATE assignment whose value is not of its column's type to that type (a
// literal is BIGINT / DECIMAL): `SET i = i + 1` over an INTEGER column narrows a BIGINT. MySQL's
// CAST neither narrows nor range-checks, so the statement leaves the range check to the store into
// the column, which only a strict sql_mode makes an error; ClickHouse's mutation gets accurateCast.
TEST_CASE("offer: an UPDATE narrowing its value to the column is one statement where the store range-checks it") {
    auto owned = std::make_unique<fed_stack_t>(
        std::vector<connection_spec_t>{{"pg", backend_type_t::PostgreSQL, "shop", "public"},
                                       {"my", backend_type_t::MySQL, "shop", ""},
                                       {"lax", backend_type_t::MySQL, "shop", ""},
                                       {"ch", backend_type_t::ClickHouse, "shop", ""}});
    auto& stack = *owned;
    for (const std::string connection : {"pg", "my", "lax", "ch"}) {
        stack.backend(connection)
            .add_table({"shop",
                        connection == "pg" ? "public" : "",
                        "counts",
                        {column("id", logical_type::BIGINT),
                         column("i", logical_type::INTEGER),
                         column("f", logical_type::FLOAT)},
                        {}});
    }
    stack.backend("my").set_sql_mode("STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION");
    stack.backend("lax").set_sql_mode("NO_ENGINE_SUBSTITUTION");
    stack.open();
    auto counts_table = [](const std::string& connection) {
        return connection + (connection == "pg" ? ".public" : ".shop") + ".counts";
    };
    auto written = [&](const std::string& connection, const std::string& set) {
        stack.backend(connection).clear();
        stack.ok("UPDATE " + counts_table(connection) + " SET " + set + " WHERE id = 1;");
        const auto writes = starting_with(stack.backend(connection).log(), "write ");
        REQUIRE(writes.size() == 1);
        return writes.front();
    };

    SECTION("an integer narrowed to INTEGER") {
        const auto pg = written("pg", "i = i + 1");
        INFO(pg);
        CHECK(pg.find("CAST(") != std::string::npos);
        // The validator's widening of `i` stays; the assignment's narrowing is the store's.
        CHECK(written("my", "i = i * 1000") ==
              "write UPDATE `shop`.`counts` SET `i` = (CAST(`i` AS SIGNED) * 1000) WHERE `id` = 1; @txn");
        const auto ch = written("ch", "i = i + 1");
        INFO(ch);
        CHECK(ch.find("accurateCast(") != std::string::npos);
        CHECK(ch.find("'Nullable(Int32)')") != std::string::npos);
        // The validator's widening of `i` holds a NULL row's NULL: a bare Int64 target refuses it.
        CHECK(ch.find("CAST(`i` AS Nullable(Int64))") != std::string::npos);
    }
    SECTION("a DOUBLE narrowed to FLOAT") {
        CHECK(written("my", "f = 2.5").find("`f` = 2.5 ") != std::string::npos);
        // otterbrix rc-8 folds the validator's CAST(1 AS DOUBLE) into the DOUBLE value 1: the sum is still DOUBLE.
        CHECK(written("my", "f = f + 1") ==
              "write UPDATE `shop`.`counts` SET `f` = (CAST(`f` AS DOUBLE) + 1) WHERE `id` = 1; @txn");
        CHECK(written("ch", "f = 2.5").find("CAST(2.5 AS Float32)") != std::string::npos);
        stack.backend("ch").clear();
        auto refused = stack.refused("UPDATE ch.shop.counts SET f = f + 1 WHERE id = 1;");
        CHECK(refused.type == core::error_code_t::unimplemented_yet);
        CHECK(starting_with(stack.backend("ch").log(), "write ").empty());
    }
    SECTION("a MySQL session without a strict sql_mode takes no narrowing assignment") {
        stack.backend("lax").clear();
        auto refused = stack.refused("UPDATE lax.shop.counts SET i = i + 1 WHERE id = 1;");
        CHECK(refused.type == core::error_code_t::unimplemented_yet);
        CHECK(std::string{refused.what}.find("strict sql_mode") != std::string::npos);
        CHECK(starting_with(stack.backend("lax").log(), "write ").empty());
        // A bound value the engine's cast takes leaves nothing to range-check.
        CHECK(written("lax", "f = 2.5").find("`f` = 2.5 ") != std::string::npos);
        CHECK(written("lax", "i = 7").find("`i` = ") != std::string::npos);
    }
    SECTION("a fraction into an integer column stays refused on MySQL and ClickHouse") {
        for (const std::string connection : {"my", "ch"}) {
            INFO(connection);
            stack.backend(connection).clear();
            CHECK(stack.refused("UPDATE " + counts_table(connection) + " SET i = 2.5 WHERE id = 1;").type ==
                  core::error_code_t::unimplemented_yet);
            CHECK(starting_with(stack.backend(connection).log(), "write ").empty());
        }
    }
}

// A ClickHouse mutation that failed on a part stays in system.mutations, retried forever, and every
// later mutation of the table fails with its error: the agent kills the mutation ClickHouse names in
// the table the statement wrote (its backend spelling), the client gets the mutation's own error, and
// the next UPDATE of the table runs.
TEST_CASE("offer: a ClickHouse mutation that failed is killed and the table takes the next UPDATE") {
    auto owned =
        std::make_unique<fed_stack_t>(std::vector<connection_spec_t>{{"ch", backend_type_t::ClickHouse, "Shop", ""}});
    auto& stack = *owned;
    stack.backend("ch").add_table(
        {"Shop", "", "Counts", {column("id", logical_type::BIGINT), column("i", logical_type::INTEGER)}, {}});
    stack.open();
    const std::string reason = "Code: 341. DB::Exception: Exception happened during execution of mutation "
                               "'mutation_4.txt' with part 'all_1_1_0' reason: 'Code: 70. DB::Exception: Value in "
                               "column Int64 cannot be safely converted into type Int32'";
    stack.backend("ch").fail_statements("3000000000", core::error_code_t::internal_error, reason);
    stack.backend("ch").clear();
    auto refused = stack.refused("UPDATE ch.shop.counts SET i = i * 3000000000 WHERE id = 1;");
    CHECK(refused.type == core::error_code_t::internal_error);
    CHECK(std::string{refused.what}.find(reason) != std::string::npos);
    const auto log = stack.backend("ch").log();
    REQUIRE(log.size() == 2);
    CHECK(log[0].rfind("write ALTER TABLE `Shop`.`Counts` UPDATE ", 0) == 0);
    CHECK(log[1] ==
          "exec KILL MUTATION WHERE database = 'Shop' AND table = 'Counts' AND mutation_id = 'mutation_4.txt'");
    stack.backend("ch").clear();
    stack.ok("UPDATE ch.shop.counts SET i = i + 1 WHERE id = 1;");
    CHECK(starting_with(stack.backend("ch").log(), "write ALTER TABLE `Shop`.`Counts` UPDATE ").size() == 1);
}

// otterbrix rc-8 hands storage_append every column of the table and names what the statement did not
// write (insert_defaults_t): a column it did not name is left out of the INSERT, so the backend fills
// its own DEFAULT; a DEFAULT cell of VALUES is the keyword where the dialect has one.
TEST_CASE("offer: an INSERT leaves what the statement did not write to the backend's DEFAULT") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        const auto& q = d.quote;
        stack.ok("INSERT INTO " + table_of(d, "orders") + " (id, note) VALUES (7, 'x');");
        auto sent = starting_with(stack.backend(d.connection).log(), "write ");
        REQUIRE_FALSE(sent.empty());
        INFO(sent.back());
        CHECK(sent.back().find("(" + q + "id" + q + ", " + q + "note" + q + ") VALUES (7, 'x')") != std::string::npos);
        CHECK(sent.back().find(q + "amount" + q) == std::string::npos);

        // DEFAULT in every row of a column: the column is left out, on every dialect.
        stack.ok("INSERT INTO " + table_of(d, "orders") + " VALUES (8, DEFAULT, 'y'), (9, DEFAULT, 'z');");
        sent = starting_with(stack.backend(d.connection).log(), "write ");
        INFO(sent.back());
        CHECK(sent.back().find("(" + q + "id" + q + ", " + q + "note" + q + ") VALUES (8, 'y'), (9, 'z')") !=
              std::string::npos);
    }
    // DEFAULT in some rows: the keyword on PostgreSQL and MySQL, refused on ClickHouse.
    for (const auto& d : dialects()) {
        INFO(d.connection);
        const std::string sql = "INSERT INTO " + table_of(d, "orders") + " VALUES (10, 1, 'p'), (11, DEFAULT, 'q');";
        if (d.kind == backend_type_t::ClickHouse) {
            CHECK(stack.refused(sql).type == core::error_code_t::unimplemented_yet);
            continue;
        }
        stack.ok(sql);
        const auto sent = starting_with(stack.backend(d.connection).log(), "write ");
        INFO(sent.back());
        CHECK(sent.back().find("VALUES (10, 1, 'p'), (11, DEFAULT, 'q')") != std::string::npos);
    }
}

// Every value DEFAULT leaves no column to write, and no dialect takes an empty column list: the first
// column is named, DEFAULT in every row. ClickHouse takes no DEFAULT cell, so there it is refused.
TEST_CASE("offer: an INSERT of DEFAULT values only names the first column") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        const auto& q = d.quote;
        const std::string sql = "INSERT INTO " + table_of(d, "orders") +
                                " VALUES (DEFAULT, DEFAULT, DEFAULT), (DEFAULT, DEFAULT, DEFAULT);";
        if (d.kind == backend_type_t::ClickHouse) {
            const auto refused = stack.refused(sql);
            CHECK(refused.type == core::error_code_t::unimplemented_yet);
            CHECK(std::string{refused.what.c_str()}.find("DEFAULT VALUES") != std::string::npos);
            continue;
        }
        stack.backend(d.connection).clear();
        stack.ok(sql);
        const auto sent = starting_with(stack.backend(d.connection).log(), "write INSERT");
        REQUIRE(sent.size() == 1);
        INFO(sent.back());
        CHECK(sent.back().find(" (" + q + "id" + q + ") VALUES (DEFAULT), (DEFAULT)") != std::string::npos);
    }
}

// A statement's DEFAULT ordinals are statement-wide, across its write messages: the second portion
// of one INSERT takes its ordinals from the first. (A mixed DEFAULT is refused on ClickHouse — the
// boundary the unit test pins — so this loop covers PostgreSQL and MySQL.)
TEST_CASE("remote INSERT keeps backend defaults across write batches") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        if (d.kind == backend_type_t::ClickHouse) {
            continue;
        }
        CAPTURE(d.connection);
        const auto limit = otterstax::federation::max_rows_per_write(d.kind);
        const auto name = table_of(d, "orders");
        const auto values = "INSERT INTO " + name + " (id, note) VALUES ";
        std::string sql = values + "(1, DEFAULT)";
        for (std::uint64_t id = 2; id <= limit; ++id) {
            sql += ", (" + std::to_string(id) + ", 'explicit')";
        }
        // The second portion holds two rows, one DEFAULT: the column is not DEFAULT in every row of
        // that chunk, so the keyword is written — at the statement's row the offset names.
        sql += ", (" + std::to_string(limit + 1) + ", DEFAULT), (" + std::to_string(limit + 2) + ", 'tail');";

        stack.backend(d.connection).clear();
        stack.ok(sql);
        stack.ok(values + "(1, DEFAULT), (2, 'next');");
        const auto writes = starting_with(stack.backend(d.connection).log(), "write INSERT");
        REQUIRE(writes.size() >= 3);
        const auto columns = " (" + d.quote + "id" + d.quote + ", " + d.quote + "note" + d.quote + ") VALUES ";
        CHECK(writes.front().find(columns + "(1, DEFAULT), (2, 'explicit')") != std::string::npos);
        CHECK(writes[writes.size() - 2].find(columns + "(" + std::to_string(limit + 1) + ", DEFAULT), (" +
                                             std::to_string(limit + 2) + ", 'tail')") != std::string::npos);
        CHECK(writes.back().find(columns + "(1, DEFAULT), (2, 'next')") != std::string::npos);
    }
}

// A second INSERT of the same transaction numbers its own rows from 0. (ClickHouse refuses a write
// inside a block, so it is left out.)
TEST_CASE("remote INSERT: two statements in one transaction keep their own DEFAULT ordinals") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        if (d.kind == backend_type_t::ClickHouse) {
            continue;
        }
        CAPTURE(d.connection);
        const auto limit = otterstax::federation::max_rows_per_write(d.kind);
        const auto name = table_of(d, "orders");
        const auto values = "INSERT INTO " + name + " (id, note) VALUES ";
        std::string first = values + "(1, DEFAULT)";
        for (std::uint64_t id = 2; id <= limit; ++id) {
            first += ", (" + std::to_string(id) + ", 'explicit')";
        }
        // Two rows in the second portion, one DEFAULT — the keyword is written at the offset.
        first += ", (" + std::to_string(limit + 1) + ", DEFAULT), (" + std::to_string(limit + 2) + ", 'tail');";

        stack.backend(d.connection).clear();
        stack.ok("BEGIN;");
        stack.ok(first);
        stack.ok(values + "(1, DEFAULT), (2, 'next');");
        stack.ok("COMMIT;");
        const auto writes = starting_with(stack.backend(d.connection).log(), "write INSERT");
        REQUIRE(writes.size() == 3);
        const auto columns = " (" + d.quote + "id" + d.quote + ", " + d.quote + "note" + d.quote + ") VALUES ";
        CHECK(writes.front().find(columns + "(1, DEFAULT), (2, 'explicit')") != std::string::npos);
        CHECK(writes[1].find(columns + "(" + std::to_string(limit + 1) + ", DEFAULT), (" + std::to_string(limit + 2) +
                             ", 'tail')") != std::string::npos);
        // Its own statement numbers from 0: row 1 takes the backend's DEFAULT, not a stale offset.
        CHECK(writes.back().find(columns + "(1, DEFAULT), (2, 'next')") != std::string::npos);
        for (const auto& write : writes) {
            CHECK(write.find(" @txn") != std::string::npos);
        }
    }
}

// rc-8's length/substring count UTF-8 characters; PostgreSQL pushes them only for a proven value
// (the column's backend type is not known to the generator) while MySQL / ClickHouse keep pushing.
TEST_CASE("offer: character functions agree with Otterbrix over UTF-8 text") {
    auto owned = make_stack();
    auto& stack = *owned;
    for (const auto& d : dialects()) {
        stack.backend(d.connection)
            .add_table({d.database,
                        d.schema,
                        "texts",
                        {column("note", logical_type::TEXT), column("offset_value", logical_type::BIGINT)},
                        {{std::string{"aébc"}, std::int64_t{2}}}});
    }
    stack.open();
    CHECK(rows_of(stack.ok("SELECT length('aébc'), substring('aébc', 2, 2), substring('aébc', -1, 3);")) ==
          std::vector<std::string>{"4|éb|a"});

    for (const auto& d : dialects()) {
        CAPTURE(d.connection);
        const auto name = table_of(d, "texts");
        const bool pg = d.kind == backend_type_t::PostgreSQL;
        const std::string length = d.kind == backend_type_t::ClickHouse ? "lengthUTF8(" : "CHAR_LENGTH(";
        const std::string slice = d.kind == backend_type_t::ClickHouse ? "substringUTF8(" : "SUBSTRING(";
        stack.backend(d.connection)
            .on_scan([length,
                      slice](const std::string& sql,
                             std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                // The literal's query reads `note` beside the calls so the block keeps its table.
                if (sql.find("'aébc'") != std::string::npos && sql.find(length) != std::string::npos) {
                    return chunk_of(resource,
                                    {column("n", logical_type::BIGINT),
                                     column("s", logical_type::TEXT),
                                     column("m", logical_type::TEXT)},
                                    {{std::int64_t{4}, std::string{"éb"}, std::string{"aébc"}}});
                }
                if (sql.find(length) != std::string::npos && sql.find(slice) != std::string::npos) {
                    return chunk_of(resource,
                                    {column("n", logical_type::BIGINT), column("s", logical_type::TEXT)},
                                    {{std::int64_t{4}, std::string{"éb"}}});
                }
                return std::nullopt;
            });
        // A *column* operand: PostgreSQL does not push it (the column's backend type is unknown);
        // MySQL and ClickHouse do. The engine answers the same rows either way.
        CHECK(rows_of(stack.ok("SELECT length(note) AS n, substring(note, 2, 2) AS s FROM " + name + ";")) ==
              std::vector<std::string>{"4|éb"});
        const auto pushed = last_read(stack, d);
        INFO(pushed);
        CHECK((pushed.find(length) != std::string::npos) == !pg);
        CHECK((pushed.find(slice) != std::string::npos) == !pg);

        CHECK(rows_of(stack.ok("SELECT substring(note, -1, 3) AS s FROM " + name + ";")) ==
              std::vector<std::string>{"a"});
        CHECK(last_read(stack, d).find(slice) == std::string::npos);

        CHECK(rows_of(stack.ok("SELECT substring(note, offset_value, 2) AS s FROM " + name + ";")) ==
              std::vector<std::string>{"éb"});
        CHECK(last_read(stack, d).find(slice) == std::string::npos);
        CHECK(rows_of(stack.ok("SELECT substring(note, 2147483648, 2) AS s FROM " + name + ";")) ==
              std::vector<std::string>{""});
        CHECK(last_read(stack, d).find(slice) == std::string::npos);

        // A literal operand is the text as it will be sent: pushed on every dialect, PostgreSQL
        // included.
        CHECK(rows_of(stack.ok("SELECT length('aébc') AS n, substring('aébc', 2, 2) AS s, note AS m FROM " + name +
                               ";")) == std::vector<std::string>{"4|éb|aébc"});
        const auto literal_pushed = last_read(stack, d);
        INFO(literal_pushed);
        CHECK(literal_pushed.find(length) != std::string::npos);
        CHECK(literal_pushed.find(slice) != std::string::npos);
    }
}

TEST_CASE("offer: #898 functions push down when equivalent and fall back or refuse DML otherwise") {
    auto owned = make_stack();
    auto& stack = *owned;
    for (const auto& d : dialects()) {
        stack.backend(d.connection)
            .add_table({d.database,
                        d.schema,
                        "fn_rows",
                        {column("id", logical_type::BIGINT),
                         column("note", logical_type::TEXT),
                         column("val", logical_type::DOUBLE)},
                        {{std::int64_t{8}, std::string{"aba"}, double{2.5}}}});
    }
    stack.open();

    for (const auto& d : dialects()) {
        CAPTURE(d.connection);
        const auto name = table_of(d, "fn_rows");
        const bool pg = d.kind == backend_type_t::PostgreSQL;
        const bool ch = d.kind == backend_type_t::ClickHouse;
        const std::string replace_fn = ch ? "replaceAll(" : "REPLACE(";
        const std::string md5_fn = ch ? "lower(hex(MD5(" : "MD5(";

        stack.backend(d.connection)
            .on_scan([replace_fn,
                      md5_fn](const std::string& sql,
                              std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                if (sql.find(replace_fn) != std::string::npos) {
                    return chunk_of(resource, {column("r", logical_type::TEXT)}, {{std::string{"zbz"}}});
                }
                if (sql.find(md5_fn) != std::string::npos) {
                    return chunk_of(resource,
                                    {column("m", logical_type::TEXT)},
                                    {{std::string{"29c3eea3f305d6b823f562ac4be35217"}}});
                }
                if (sql.find("BTRIM(") != std::string::npos) {
                    return chunk_of(resource, {column("b", logical_type::TEXT)}, {{std::string{"b"}}});
                }
                return std::nullopt;
            });

        // Pushdown on all 3 dialects: replace and md5.
        CHECK(rows_of(stack.ok("SELECT replace(note, 'a', 'z') AS r FROM " + name + ";")) ==
              std::vector<std::string>{"zbz"});
        CHECK(last_read(stack, d).find(replace_fn) != std::string::npos);

        CHECK(rows_of(stack.ok("SELECT md5(note) AS m FROM " + name + ";")) ==
              std::vector<std::string>{"29c3eea3f305d6b823f562ac4be35217"});
        CHECK(last_read(stack, d).find(md5_fn) != std::string::npos);

        // Two-argument btrim: pushed on PostgreSQL, falls back to otterbrix on MySQL & ClickHouse.
        CHECK(rows_of(stack.ok("SELECT btrim(note, 'a') AS b FROM " + name + ";")) == std::vector<std::string>{"b"});
        CHECK((last_read(stack, d).find("BTRIM(") != std::string::npos) == pg);

        // round(double): refused everywhere (half-away-from-zero vs ties-to-even), evaluated by engine.
        CHECK(rows_of(stack.ok("SELECT round(val) AS rv FROM " + name + ";")) == std::vector<std::string>{"3.000000"});
        const auto round_read = last_read(stack, d);
        CHECK(round_read.find("ROUND(") == std::string::npos);
        CHECK(round_read.find("round(") == std::string::npos);

        // to_oct: refused everywhere on SELECT (engine evaluates it) and refused on remote UPDATE without writing.
        CHECK(rows_of(stack.ok("SELECT to_oct(id) AS o FROM " + name + ";")) == std::vector<std::string>{"10"});
        CHECK(last_read(stack, d).find("OCT(") == std::string::npos);

        const auto writes_before = starting_with(stack.backend(d.connection).log(), "write ").size();
        const auto bad_update = stack.refused("UPDATE " + name + " SET note = to_oct(id) WHERE id = 8;");
        CHECK(bad_update.type == core::error_code_t::unimplemented_yet);
        CHECK(starting_with(stack.backend(d.connection).log(), "write ").size() == writes_before);

        // A DELETE whose WHERE holds to_oct is refused the same way: nothing is written.
        const auto bad_delete = stack.refused("DELETE FROM " + name + " WHERE to_oct(id) = '10';");
        CHECK(bad_delete.type == core::error_code_t::unimplemented_yet);
        CHECK(starting_with(stack.backend(d.connection).log(), "write ").size() == writes_before);

        // Two-argument btrim in UPDATE: refused without writing on MySQL & ClickHouse.
        if (!pg) {
            const auto bad_trim_update = stack.refused("UPDATE " + name + " SET note = btrim(note, 'a') WHERE id = 8;");
            CHECK(bad_trim_update.type == core::error_code_t::unimplemented_yet);
            CHECK(starting_with(stack.backend(d.connection).log(), "write ").size() == writes_before);
        }
    }
}

TEST_CASE("offer: a filtered aggregate with CASE is one statement of each dialect") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        // The pushed statement is answered as a backend would (one row per group); a plain scan gets the
        // canned rows and the engine sums them — the same rows either way: the statement decides.
        stack.backend(d.connection)
            .on_scan([](const std::string& sql,
                        std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                if (sql.find("CASE WHEN") == std::string::npos) {
                    return std::nullopt;
                }
                return chunk_of(resource,
                                {column("note", logical_type::TEXT), column("s", logical_type::BIGINT)},
                                {{std::string{"a"}, std::int64_t{0}},
                                 {std::string{"b"}, std::int64_t{50}},
                                 {std::string{"c"}, std::int64_t{500}}});
            });
        auto cursor = stack.ok("SELECT note, sum(CASE WHEN amount > 10 THEN amount ELSE 0 END) AS s FROM " +
                               table_of(d, "orders") + " GROUP BY note ORDER BY note;");
        CHECK(rows_of(cursor) == std::vector<std::string>{"a|0", "b|50", "c|500"});
        const auto sql = last_read(stack, d);
        INFO(sql);
        CHECK(sql.find("CASE WHEN") != std::string::npos);
        CHECK(sql.find("GROUP BY") != std::string::npos);
    }
}

TEST_CASE("offer: a CASE the dialect cannot say stays with otterbrix") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    const auto& d = dialects()[1]; // MySQL
    auto cursor = stack.ok("SELECT sum(CASE WHEN cbrt(amount) > 3 THEN amount ELSE 0 END) AS s FROM " +
                           table_of(d, "orders") + ";");
    CHECK(rows_of(cursor) == std::vector<std::string>{"550"});
    const auto sql = last_read(stack, d);
    INFO(sql);
    CHECK(sql.find("CASE") == std::string::npos);
}

TEST_CASE("offer: a window keeps the outer filter and the window itself in the engine") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    for (const auto& d : dialects()) {
        INFO(d.connection);
        stack.backend(d.connection)
            .on_scan([](const std::string& /*sql*/,
                        std::pmr::memory_resource* resource) -> std::optional<components::vector::data_chunk_t> {
                return chunk_of(resource,
                                {column("id", logical_type::BIGINT),
                                 column("amount", logical_type::BIGINT),
                                 column("note", logical_type::TEXT)},
                                {{std::int64_t{1}, std::int64_t{0}, std::string{"a"}},
                                 {std::int64_t{2}, std::int64_t{0}, std::string{"b"}},
                                 {std::int64_t{3}, std::int64_t{0}, std::string{"c"}}});
            });
        auto cursor = stack.ok("SELECT s.id, s.rn FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM " +
                               table_of(d, "orders") + ") s WHERE s.id > 1 ORDER BY s.id;");
        CHECK(rows_of(cursor) == std::vector<std::string>{"2|2", "3|3"});
        const auto reads = starting_with(stack.backend(d.connection).log(), "scan ");
        REQUIRE_FALSE(reads.empty());
        for (const auto& sql : reads) {
            INFO(sql);
            CHECK(sql.find("row_number") == std::string::npos);
            CHECK(sql.find("OVER") == std::string::npos);
            CHECK(sql.find("WHERE") == std::string::npos);
            CHECK(sql.find("> 1") == std::string::npos);
        }
    }
}
