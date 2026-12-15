// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax
//
// One physical backend, several config aliases (OTTERSTAX-224). Connections whose
// (dialect, host, port, username, database) match share one backend_pool_t, so an alias
// borrows its sibling's idle agents; each alias keeps its own alias_actor_t, its own
// pins and waiters, and every answer names the alias that issued the call.
//
// The fake server is one per test through fake_servers_t::share: the aliases reach one
// physical server, as two entries of one config.yaml would.

#include "fake_servers.hpp"
#include "session_stack.hpp"

#include "backends/remote_backends.hpp"
#include "runtime/runtime.hpp"

#include <catch2/catch_all.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

using namespace otterstax::test;
using components::types::logical_type;
using fakebackend::column;
using code = core::error_code_t;

namespace {
    using namespace std::chrono_literals;

    // shop.orders (id BIGINT): 1, 2. The database the MySQL discovery lists.
    fakebackend::canned_table_t shop_orders() {
        return {"shop",
                "public",
                "orders",
                {column("id", logical_type::BIGINT)},
                {{std::int64_t{1}}, {std::int64_t{2}}}};
    }

    // One config entry. Two entries are one pool exactly when every key field matches; the alias is not
    // part of it.
    config::MysqlConnectionDesc mysql_entry(const char* alias,
                                            const char* host,
                                            const char* port = "3306",
                                            const char* password = "pw",
                                            int pool_size = 2) {
        return config::MysqlConnectionDesc{.alias = alias,
                                           .host = host,
                                           .port = port,
                                           .username = "demo",
                                           .password = password,
                                           .database = "shop",
                                           .pool_size = pool_size};
    }

    std::string select_orders(const std::string& alias) { return "SELECT id FROM " + alias + ".shop.orders;"; }

    bool mentions(const core::error_t& error, std::string_view text) {
        return std::string{error.what.c_str()}.find(text) != std::string::npos;
    }

    bool wait_until(const std::function<bool()>& done, std::chrono::milliseconds timeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!done()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    otterstax::federation::alias_actor_t& actor_of(otterstax::backends::remote_backends_t& remote,
                                                        std::string_view alias) {
        auto* actor = remote.actor(alias);
        REQUIRE(actor != nullptr);
        return *actor;
    }

    // A session inside an open block: BEGIN, then one remote read that pins the block's agent.
    otterstax::session::session_ptr open_block(session_stack_owner& owner, const std::string& select_sql) {
        auto session = owner.open_session();
        const auto stack = owner.stack().on(session->address());
        run_session_or_fail(stack, 1, "BEGIN;");
        run_session_or_fail(stack, 2, select_sql);
        return session;
    }

    // runtime_t + remote_backends_t without an engine, for the open error session_stack_owner would
    // FAIL on. A refused open returns in the grouping phase, before any actor is spawned.
    struct bare_remote_t {
        explicit bare_remote_t(const config::ConnectionsConfig& connections,
                               otterstax::backends::connector_factories_t connectors = fake_servers_t::connectors())
            : backends_(runtime_.resource(),
                        otterstax::backends::remote_backends_options_t{.connectors = std::move(connectors),
                                                                       .runtime = &runtime_}) {
            error_ = backends_.open(connections, config::ConnectionRetryConfig{});
        }

        otterstax::runtime::runtime_t runtime_{test_runtime_config()};
        otterstax::backends::remote_backends_t backends_;
        core::error_t error_{core::error_t::no_error()};
    };

    // Two aliases ("a", "b") sharing one physical MySQL backend ("shared-host", pool_size 2 each).
    struct shared_pair_t {
        explicit shared_pair_t(const char* dir_prefix,
                               const char* port_a = "3306",
                               const char* port_b = "3306",
                               const std::function<void(fake_servers_t&, stack_options_t&)>& customize = {}) {
            servers.add("a", backend_type_t::MySQL).add_table(shop_orders());
            servers.share("b", "a");
            stack_options_t options;
            options.connectors = fake_servers_t::connectors();
            options.connections.mysql.push_back(mysql_entry("a", "shared-host", port_a));
            options.connections.mysql.push_back(mysql_entry("b", "shared-host", port_b));
            if (customize) {
                customize(servers, options);
            }
            owner.emplace(unique_test_dir(dir_prefix), options);
        }

        otterstax::federation::alias_actor_t& actor(std::string_view alias) {
            return actor_of(owner->remote(), alias);
        }

        fake_servers_t servers;
        std::optional<session_stack_owner> owner;
    };
} // namespace

TEST_CASE("backend sharing: two aliases on one key get one pool") {
    {
        shared_pair_t pair("otterstax_backend_sharing_key");
        CHECK(pair.owner->remote().backend_pool_count() == 1);
        CHECK(pair.owner->remote().actor("a") != nullptr);
        CHECK(pair.owner->remote().actor("b") != nullptr);
    }
    {
        // The control: the same shape over two host names — two physical backends, two pools.
        fake_servers_t servers;
        servers.add("x", backend_type_t::MySQL).add_table(shop_orders());
        servers.add("y", backend_type_t::MySQL).add_table(shop_orders());
        stack_options_t options;
        options.connectors = fake_servers_t::connectors();
        options.connections.mysql.push_back(mysql_entry("x", "host-x"));
        options.connections.mysql.push_back(mysql_entry("y", "host-y"));
        session_stack_owner owner(unique_test_dir("otterstax_backend_sharing_key_control"), options);
        CHECK(owner.remote().backend_pool_count() == 2);
    }
}

TEST_CASE("backend sharing: an alias borrows its sibling's idle agents") {
    {
        shared_pair_t pair("otterstax_backend_sharing_borrow");
        REQUIRE(pair.owner->remote().backend_pool_count() == 1);
        auto& a = pair.actor("a");
        auto& b = pair.actor("b");

        // Capacity 4 (2 + 2): four blocks of alias "a" all hold an agent, more than its own two.
        std::vector<otterstax::session::session_ptr> blocks;
        for (int i = 0; i < 4; ++i) {
            blocks.push_back(open_block(*pair.owner, select_orders("a")));
        }
        CHECK(a.pinned() == 4);
        CHECK(b.pinned() == 0);

        blocks.clear();
        CHECK(wait_until([&] { return a.pinned() == 0 && b.pinned() == 0; }, 30s));
    }
    {
        // The control: without the shared key, alias "x" owns two agents only, so its third block waits.
        stack_options_t options;
        options.connections.mysql = mock_mysql({"x", "y"});
        options.connections.mysql[0].pool_size = 2;
        options.connections.mysql[1].pool_size = 2;
        session_stack_owner control(unique_test_dir("otterstax_backend_sharing_nonshared"), options);
        REQUIRE(control.remote().backend_pool_count() == 2);
        auto& x = actor_of(control.remote(), "x");
        x.set_checkout_timeout(200ms);
        const std::string select = "SELECT * FROM x.db.\"table\";";

        std::vector<otterstax::session::session_ptr> blocks;
        blocks.push_back(open_block(control, select));
        blocks.push_back(open_block(control, select));
        REQUIRE(x.pinned() == 2);

        auto third = control.open_session();
        const auto third_stack = control.stack().on(third->address());
        run_session_or_fail(third_stack, 1, "BEGIN;");
        auto refused = run_session_sql_payload(third_stack, 2, select);
        REQUIRE(refused.has_error());
        INFO(refused.error().what.c_str());
        CHECK(refused.error().type == code::io_error);
        CHECK(mentions(refused.error(), "pool_size 2"));

        blocks.clear();
        CHECK(wait_until([&] { return x.pinned() == 0; }, 30s));
    }
}

TEST_CASE("backend sharing: a fifth block waits for the shared capacity") {
    shared_pair_t pair("otterstax_backend_sharing_fifth");
    REQUIRE(pair.owner->remote().backend_pool_count() == 1);
    auto& a = pair.actor("a");
    a.set_checkout_timeout(200ms);

    std::vector<otterstax::session::session_ptr> blocks;
    for (int i = 0; i < 4; ++i) {
        blocks.push_back(open_block(*pair.owner, select_orders("a")));
    }
    REQUIRE(a.pinned() == 4);

    // The shared capacity is spent: the fifth block is answered the checkout timeout, naming the
    // issuing alias and the pool's capacity, instead of waiting forever.
    auto fifth = pair.owner->open_session();
    const auto fifth_stack = pair.owner->stack().on(fifth->address());
    run_session_or_fail(fifth_stack, 1, "BEGIN;");
    auto refused = run_session_sql_payload(fifth_stack, 2, select_orders("a"));
    REQUIRE(refused.has_error());
    INFO(refused.error().what.c_str());
    CHECK(refused.error().type == code::io_error);
    CHECK(mentions(refused.error(), "\"a\""));
    CHECK(mentions(refused.error(), "pool_size 4"));

    blocks.clear();
    fifth.reset();
    CHECK(wait_until([&] { return a.pinned() == 0; }, 30s));
}

TEST_CASE("backend sharing: closing one alias's session leaves the sibling's block alone") {
    shared_pair_t pair("otterstax_backend_sharing_close");
    REQUIRE(pair.owner->remote().backend_pool_count() == 1);
    auto& a = pair.actor("a");
    auto& b = pair.actor("b");

    auto block_a = open_block(*pair.owner, select_orders("a"));
    auto block_b = open_block(*pair.owner, select_orders("b"));
    REQUIRE(a.pinned() == 1);
    REQUIRE(b.pinned() == 1);
    const auto b_session = block_b->address();

    // Closing a's connection ends only a's transaction on the shared pool.
    block_a.reset();
    CHECK(wait_until([&] { return a.pinned() == 0; }, 30s));
    CHECK(b.pinned() == 1);
    CHECK(b.waiting() == 0);

    // b's block still runs on the agent it pinned.
    const auto b_stack = pair.owner->stack().on(b_session);
    run_session_or_fail(b_stack, 3, select_orders("b"));
    CHECK(b.pinned() == 1);
    run_session_or_fail(b_stack, 4, "COMMIT;");
    CHECK(wait_until([&] { return b.pinned() == 0; }, 30s));
}

TEST_CASE("backend sharing: an error names the alias that issued the call") {
    shared_pair_t pair("otterstax_backend_sharing_alias");
    REQUIRE(pair.owner->remote().backend_pool_count() == 1);
    const auto stack = pair.owner->stack();
    run_session_or_fail(stack, 1, select_orders("a"));
    run_session_or_fail(stack, 2, select_orders("b"));

    // One physical server fails a statement of either alias; the answer comes from the agent of a
    // shared pool, so it must name the caller, never the alias the agent was built with.
    pair.servers.server("a").set_down(true);

    auto via_b = run_session_sql_payload(stack, 3, select_orders("b"));
    REQUIRE(via_b.has_error());
    INFO(via_b.error().what.c_str());
    CHECK(via_b.error().type == code::io_error);
    CHECK(mentions(via_b.error(), "unreachable"));
    CHECK(mentions(via_b.error(), "'b'"));
    CHECK_FALSE(mentions(via_b.error(), "'a'"));

    auto via_a = run_session_sql_payload(stack, 4, select_orders("a"));
    REQUIRE(via_a.has_error());
    INFO(via_a.error().what.c_str());
    CHECK(via_a.error().type == code::io_error);
    CHECK(mentions(via_a.error(), "'a'"));
    CHECK_FALSE(mentions(via_a.error(), "'b'"));
}

TEST_CASE("backend sharing: a backend refusal names the alias that issued the call") {
    shared_pair_t pair("otterstax_backend_sharing_refusal",
                       "3306",
                       "3306",
                       [](fake_servers_t& servers, stack_options_t& options) {
                           servers.server("a").add_table({"shop",
                                                          "public",
                                                          "other",
                                                          {column("id", logical_type::BIGINT)},
                                                          {{std::int64_t{1}}, {std::int64_t{2}}}});
                           options.connections.mysql.back().table = "other";
                       });
    REQUIRE(pair.owner->remote().backend_pool_count() == 1);

    // The two aliases generate different SQL (a reads orders, b reads its one table other), so the
    // backend can refuse only b's statement. The connection actor names the alias that issued the
    // call, never the sibling.
    pair.servers.server("a").fail_statements("other", code::internal_error, "refused by the backend");
    auto via_b = run_session_sql_payload(pair.owner->stack(), 1, "SELECT id FROM b.shop.other;");
    REQUIRE(via_b.has_error());
    INFO(via_b.error().what.c_str());
    CHECK(via_b.error().type == code::internal_error);
    CHECK(mentions(via_b.error(), "refused by the backend"));
    CHECK(mentions(via_b.error(), "'b'"));
    CHECK_FALSE(mentions(via_b.error(), "'a'"));

    auto via_a = run_session_sql_payload(pair.owner->stack(), 2, select_orders("a"));
    INFO((via_a.has_error() ? via_a.error().what.c_str() : "ok"));
    REQUIRE_FALSE(via_a.has_error());
    CHECK(via_a.value().reported_rows() == 2);
}

TEST_CASE("backend sharing: a write error names the alias that issued the call") {
    shared_pair_t pair("otterstax_backend_sharing_write");
    REQUIRE(pair.owner->remote().backend_pool_count() == 1);

    // A write of alias b fails on the shared backend: the actor's write wraps the agent's
    // backend-level error with b's alias, not the sibling's.
    pair.servers.server("a").fail_writes(code::internal_error);
    auto via_b = run_session_sql_payload(pair.owner->stack(), 1, "INSERT INTO b.shop.orders (id) VALUES (9);");
    REQUIRE(via_b.has_error());
    INFO(via_b.error().what.c_str());
    CHECK(via_b.error().type == code::internal_error);
    CHECK(mentions(via_b.error(), "refused"));
    CHECK(mentions(via_b.error(), "'b'"));
    CHECK_FALSE(mentions(via_b.error(), "'a'"));
}

TEST_CASE("backend sharing: different passwords refuse startup") {
    fake_servers_t servers;
    servers.add("first", backend_type_t::MySQL).add_table(shop_orders());
    servers.share("second", "first");
    config::ConnectionsConfig connections;
    connections.mysql.push_back(mysql_entry("first", "shared-host", "3306", "pw-alpha-secret"));
    connections.mysql.push_back(mysql_entry("second", "shared-host", "3306", "pw-beta-secret"));

    // No INFO of the error here: a message that leaked a password must not be printed by the test.
    bare_remote_t remote(connections);
    REQUIRE(remote.error_.contains_error());
    CHECK(remote.error_.type == code::invalid_parameter);
    const std::string text{remote.error_.what.c_str()};
    CHECK(text.find("'first'") != std::string::npos);
    CHECK(text.find("'second'") != std::string::npos);
    const bool leaked =
        text.find("pw-alpha-secret") != std::string::npos || text.find("pw-beta-secret") != std::string::npos;
    CHECK_FALSE(leaked);
}

TEST_CASE("backend sharing: an empty port and the dialect default are one backend") {
    shared_pair_t pair("otterstax_backend_sharing_port", "", "3306");
    CHECK(pair.owner->remote().backend_pool_count() == 1);
}

TEST_CASE("backends+aliases: shared aliases use one pool and separate backends stay isolated") {
    fake_servers_t servers;
    servers.add("my_oltp", backend_type_t::MySQL).add_table(shop_orders());
    servers.share("my_reports", "my_oltp");

    stack_options_t options;
    options.connectors = fake_servers_t::connectors();
    options.connections.backends.push_back(config::BackendDesc{
        .name = "my_oltp",
        .kind = backend_type_t::MySQL,
        .host = "same-host",
        .port = "3306",
        .username = "demo",
        .password = "pw",
        .database = "shop",
        .pool = config::BackendPoolConfig{.max_size = 2, .min_size = 1, .checkout_timeout_ms = 200},
    });
    options.connections.backends.push_back(config::BackendDesc{
        .name = "my_reports",
        .kind = backend_type_t::MySQL,
        .host = "same-host",
        .port = "3306",
        .username = "demo",
        .password = "pw",
        .database = "shop",
        .pool = config::BackendPoolConfig{.max_size = 1, .min_size = 1, .checkout_timeout_ms = 200},
    });
    options.connections.aliases.push_back(config::AliasDesc{.alias = "a", .backend = "my_oltp"});
    options.connections.aliases.push_back(config::AliasDesc{.alias = "b", .backend = "my_oltp"});
    options.connections.aliases.push_back(config::AliasDesc{.alias = "r", .backend = "my_reports"});

    session_stack_owner owner(unique_test_dir("otterstax_backends_aliases_isolation"), options);
    auto& remote = owner.remote();
    REQUIRE(remote.backend_pool_count() == 2);

    auto& a = actor_of(remote, "a");
    auto& b = actor_of(remote, "b");
    auto& r = actor_of(remote, "r");

    // Exhaust my_reports (max_size=1): a second block on r times out, while my_oltp (a, b) is unaffected.
    auto r_block = open_block(owner, select_orders("r"));
    REQUIRE(r.pinned() == 1);

    auto r_second = owner.open_session();
    const auto r_second_stack = owner.stack().on(r_second->address());
    run_session_or_fail(r_second_stack, 1, "BEGIN;");
    auto r_refused = run_session_sql_payload(r_second_stack, 2, select_orders("r"));
    REQUIRE(r_refused.has_error());
    CHECK(r_refused.error().type == code::io_error);
    CHECK(mentions(r_refused.error(), "pool_size 1"));

    // On my_oltp (max_size=2 shared by a and b): 1 block on a + 1 block on b fill the pool, 3rd times out.
    auto a_block = open_block(owner, select_orders("a"));
    auto b_block = open_block(owner, select_orders("b"));
    CHECK(a.pinned() == 1);
    CHECK(b.pinned() == 1);

    auto a_third = owner.open_session();
    const auto a_third_stack = owner.stack().on(a_third->address());
    run_session_or_fail(a_third_stack, 1, "BEGIN;");
    auto a_refused = run_session_sql_payload(a_third_stack, 2, select_orders("a"));
    REQUIRE(a_refused.has_error());
    CHECK(a_refused.error().type == code::io_error);
    CHECK(mentions(a_refused.error(), "pool_size 2"));

    r_second.reset();
    a_third.reset();
    r_block.reset();
    a_block.reset();
    b_block.reset();
    CHECK(wait_until([&] { return a.pinned() == 0 && b.pinned() == 0 && r.pinned() == 0; }, 30s));
}
