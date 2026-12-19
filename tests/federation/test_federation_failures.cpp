// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

// A statement reading several connections of which one refuses: its error is the statement's, at once,
// whatever the order of the plan; the reads of the statement not sent yet are sent to no backend; the
// statements beside it and after it are untouched.

#include "federation_fixture.hpp"

#include <thread>

using namespace fedtest;
using namespace std::chrono_literals;

namespace {

    constexpr auto slow = 1500ms;
    // Well under `slow`: the answer did not wait for the slow backend.
    constexpr auto at_once = 700ms;

    // pg holds two tables on one physical connection, my and ch one each on two.
    std::unique_ptr<fed_stack_t> make_stack() {
        auto owned = std::make_unique<fed_stack_t>(
            std::vector<connection_spec_t>{{"pg", backend_type_t::PostgreSQL, "shop", "public", 1},
                                           {"my", backend_type_t::MySQL, "bill", ""},
                                           {"ch", backend_type_t::ClickHouse, "ev", ""}});
        auto& stack = *owned;
        const std::vector<complex_logical_type> columns{column("id", logical_type::BIGINT),
                                                        column("note", logical_type::TEXT)};
        const std::vector<row_t> rows{{std::int64_t{1}, std::string{"a"}}};
        stack.backend("pg").add_table({"shop", "public", "t", columns, rows});
        stack.backend("pg").add_table({"shop", "public", "u", columns, rows});
        stack.backend("my").add_table({"bill", "", "t", columns, rows});
        stack.backend("ch").add_table({"ev", "", "t", columns, rows});
        return owned;
    }

    struct timed_t {
        core::error_t error;
        std::chrono::steady_clock::duration elapsed;
    };

    timed_t refused_in(fed_stack_t& stack, const std::string& text) {
        const auto started = std::chrono::steady_clock::now();
        auto error = stack.refused(text);
        return {std::move(error), std::chrono::steady_clock::now() - started};
    }

    std::size_t scans(fed_stack_t& stack, const std::string& connection) {
        return starting_with(stack.backend(connection).log(), "scan ").size();
    }

    // pg.t and pg.u are not joined with each other, so each is a statement of its own.
    const std::string three_branches = "SELECT a.id FROM pg.public.t a JOIN my.bill.t b ON a.id = b.id "
                                       "JOIN pg.public.u c ON c.id = b.id;";

} // namespace

TEST_CASE("failures: a JOIN answers the error of the branch that failed, not waiting for the others") {
    for (const std::string text : {"SELECT a.id FROM pg.public.t a JOIN my.bill.t b ON a.id = b.id;",
                                   "SELECT a.id FROM my.bill.t b JOIN pg.public.t a ON a.id = b.id;",
                                   "SELECT id FROM pg.public.t UNION ALL SELECT id FROM my.bill.t;",
                                   "SELECT id FROM pg.public.t WHERE id IN (SELECT id FROM my.bill.t);"}) {
        INFO(text);
        auto owned = make_stack();
        auto& stack = *owned;
        stack.open();
        stack.backend("pg").answer_later(slow);
        stack.backend("my").fail_statements("`t`", core::error_code_t::division_by_zero, "my refused");
        const auto [error, elapsed] = refused_in(stack, text);
        CHECK(error.type == core::error_code_t::division_by_zero);
        CHECK(std::string{error.what}.find("my refused") != std::string::npos);
        CHECK(elapsed < at_once);
    }
}

TEST_CASE("failures: a read waiting for an agent is not sent once its statement failed") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    stack.backend("pg").answer_later(300ms);
    stack.backend("my").fail_statements("`t`", core::error_code_t::division_by_zero);
    CHECK(stack.refused(three_branches).type == core::error_code_t::division_by_zero);
    std::this_thread::sleep_for(800ms);
    // One of pg's reads was running when my refused; the other one waited for the same connection.
    CHECK(scans(stack, "pg") == 1);
    CHECK(stack.actor("pg").waiting() == 0);
}

TEST_CASE("failures: a branch that failed stops the next one of its own connection") {
    for (const bool block : {false, true}) {
        INFO("block " << block);
        auto owned = make_stack();
        auto& stack = *owned;
        stack.open();
        stack.backend("pg").fail_statements("public", core::error_code_t::division_by_zero);
        if (block) {
            stack.ok("BEGIN;");
        }
        CHECK(stack.refused(three_branches).type == core::error_code_t::division_by_zero);
        if (block) {
            stack.ok("ROLLBACK;");
        }
        CHECK(scans(stack, "pg") == 1);
        // Nor refused by the backend transaction the first one broke.
        CHECK(starting_with(stack.backend("pg").log(), "aborted").empty());
        CHECK(stack.actor("pg").pinned() == 0);
        CHECK(stack.actor("my").pinned() == 0);
    }
}

TEST_CASE("failures: a BEGIN the backend refuses stops the reads that wait for it") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    stack.backend("pg").fail_statements("BEGIN", core::error_code_t::division_by_zero);
    stack.ok("BEGIN;");
    CHECK(stack.refused(three_branches).type == core::error_code_t::division_by_zero);
    stack.ok("ROLLBACK;");
    // No read of the block ran outside the backend transaction it never got.
    CHECK(scans(stack, "pg") == 0);
    CHECK(stack.actor("pg").pinned() == 0);
    CHECK(stack.actor("my").pinned() == 0);
}

TEST_CASE("failures: the next statement of the session and another session's are untouched") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    stack.backend("pg").answer_later(300ms);
    stack.backend("my").fail_statements("`t`", core::error_code_t::division_by_zero);
    // Another session's read waits in pg's queue beside the failing statement's.
    std::vector<std::string> other_rows;
    std::thread other([&] {
        components::session::session_id_t session;
        std::this_thread::sleep_for(50ms);
        auto cursor = stack.sql(session, "SELECT id FROM pg.public.u;");
        if (cursor->is_success()) {
            other_rows = rows_of(cursor);
        }
    });
    static_cast<void>(stack.refused(three_branches));
    // pg still runs the read it was sent: this one waits for it and answers.
    CHECK(rows_of(stack.ok("SELECT note FROM pg.public.t;")) == std::vector<std::string>{"a"});
    other.join();
    CHECK(other_rows == std::vector<std::string>{"1"});
}

TEST_CASE("failures: a block goes on from its savepoint after a JOIN failed in it") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    stack.backend("my").fail_statements("`t`", core::error_code_t::division_by_zero);
    stack.ok("BEGIN;");
    stack.ok("INSERT INTO pg.public.t VALUES (2, 'b');");
    stack.ok("SAVEPOINT a;");
    stack.backend("pg").answer_later(300ms);
    static_cast<void>(stack.refused(three_branches));
    stack.ok("ROLLBACK TO a;");
    stack.ok("INSERT INTO pg.public.t VALUES (3, 'c');");
    stack.ok("COMMIT;");
    const auto seen = stack.backend("pg").changes();
    REQUIRE_FALSE(seen.empty());
    CHECK(seen.front() == "begin");
    CHECK(seen.back() == "commit");
    for (const auto& line : starting_with(seen, "write ")) {
        INFO(line);
        CHECK(line.ends_with("@txn"));
    }
    CHECK(starting_with(seen, "write ").size() == 2);
    CHECK(stack.actor("pg").pinned() == 0);
    CHECK(stack.actor("my").pinned() == 0);
}

TEST_CASE("failures: an INSERT ... SELECT whose source failed writes nothing") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    stack.backend("my").fail_statements("`t`", core::error_code_t::division_by_zero);
    CHECK(stack.refused("INSERT INTO pg.public.u SELECT c.id, c.note FROM ch.ev.t c JOIN my.bill.t b ON b.id = c.id;")
              .type == core::error_code_t::division_by_zero);
    CHECK(starting_with(stack.backend("pg").changes(), "write ").empty());
    CHECK(stack.actor("pg").pinned() == 0);
}

TEST_CASE("failures: of two branches that fail, the first error is the statement's") {
    auto owned = make_stack();
    auto& stack = *owned;
    stack.open();
    stack.backend("pg").answer_later(slow);
    stack.backend("pg").fail_statements("public", core::error_code_t::io_error);
    stack.backend("my").fail_statements("`t`", core::error_code_t::division_by_zero);
    const auto [error, elapsed] = refused_in(stack, "SELECT a.id FROM pg.public.t a JOIN my.bill.t b ON a.id = b.id;");
    CHECK(error.type == core::error_code_t::division_by_zero);
    CHECK(elapsed < at_once);
}
