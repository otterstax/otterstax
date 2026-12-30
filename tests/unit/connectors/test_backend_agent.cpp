// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

// Vertical backend sessions, pools, and actors driven over fake connectors without an engine.

#include "backends/clickhouse/session.hpp"
#include "backends/common/backend_actor.hpp"
#include "backends/common/backend_pool.hpp"
#include "backends/mysql/session.hpp"
#include "backends/postgresql/session.hpp"
#include "tests/mock/fake_backend.hpp"

#include <actor-zeta/scheduler/sharing_scheduler.hpp>
#include <actor-zeta/spawn.hpp>
#include <catch2/catch_all.hpp>
#include <components/casts/default_casts.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <memory_resource>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

using namespace fakebackend;
namespace bk = otterstax::backends;
namespace bk_pg = otterstax::backends::postgresql;
namespace bk_my = otterstax::backends::mysql;
namespace bk_ch = otterstax::backends::clickhouse;
using bk::transaction_step_t;

namespace {
    using sched_t = actor_zeta::scheduler::sharing_scheduler;

    struct sched_holder_t {
        explicit sched_holder_t(std::size_t threads)
            : pool(std::make_unique<sched_t>(threads, 1000)) {
            pool->start();
        }
        ~sched_holder_t() { stop(); }
        void stop() {
            if (running) {
                pool->stop();
                running = false;
            }
        }
        std::unique_ptr<sched_t> pool;
        bool running{true};
    };

    struct casts_holder_t {
        explicit casts_holder_t(std::pmr::memory_resource* resource)
            : registry(resource) {
            components::casts::register_default_casts(registry);
        }
        components::casts::cast_registry_t registry;
    };

    struct pg_session_stack_t {
        explicit pg_session_stack_t(int number = 1)
            : casts(&resource)
            , server(backend_type_t::PostgreSQL) {
            auto connector = std::make_unique<fake_pg_t>(server, number);
            raw = connector.get();
            session = actor_zeta::spawn<bk_pg::pg_session_t>(&resource, "c", std::move(connector), &casts.registry);
        }
        ~pg_session_stack_t() {
            session->cancel();
            sched.stop();
        }

        template<typename Method, typename... Args>
        auto send(Method method, Args&&... args) {
            auto [needs_sched, future] = actor_zeta::send(session.get(),
                                                          method,
                                                          std::forward<Args>(args)...,
                                                          static_cast<bk::backend_actor_t*>(nullptr));
            if (needs_sched) {
                sched.pool->enqueue(session.get());
            }
            return std::move(future);
        }
        core::error_t step(transaction_step_t st, std::string savepoint = {}) {
            return wait_ready(send(&bk_pg::pg_session_t::step, st, std::move(savepoint)));
        }
        bk_pg::pg_session_t::rows_t read(std::string sql) {
            return wait_ready(send(&bk_pg::pg_session_t::read,
                                   std::move(sql),
                                   std::vector<components::types::complex_logical_type>{},
                                   core::date::time_zone_t{},
                                   true,
                                   std::uint64_t{1}));
        }
        core::result_wrapper_t<bk::write_answer_t> write(std::string sql) {
            return wait_ready(send(&bk_pg::pg_session_t::write, std::move(sql)));
        }

        std::pmr::synchronized_pool_resource resource;
        casts_holder_t casts;
        fake_backend_t server;
        sched_holder_t sched{2};
        fake_pg_t* raw{nullptr};
        std::unique_ptr<bk_pg::pg_session_t, actor_zeta::pmr::deleter_t> session{
            nullptr,
            actor_zeta::pmr::deleter_t{std::pmr::new_delete_resource()}};
    };

    struct mysql_session_stack_t {
        explicit mysql_session_stack_t(int number = 1)
            : casts(&resource)
            , server(backend_type_t::MySQL) {
            session = actor_zeta::spawn<bk_my::mysql_session_t>(&resource, "c", &casts.registry);
            auto connector = std::make_unique<fake_mysql_t>(server, number);
            raw = connector.get();
            session->attach(std::move(connector));
        }
        ~mysql_session_stack_t() {
            session->cancel();
            sched.stop();
        }

        template<typename Method, typename... Args>
        auto send(Method method, Args&&... args) {
            auto [needs_sched, future] = actor_zeta::send(session.get(),
                                                          method,
                                                          std::forward<Args>(args)...,
                                                          static_cast<bk::backend_actor_t*>(nullptr));
            if (needs_sched) {
                sched.pool->enqueue(session.get());
            }
            return std::move(future);
        }
        core::error_t step(transaction_step_t st, std::string savepoint = {}) {
            return wait_ready(send(&bk_my::mysql_session_t::step, st, std::move(savepoint)));
        }
        core::result_wrapper_t<bk::write_answer_t>
        write(std::string sql, bk::write_kind_t kind = bk::write_kind_t::insert, bool strict_store = false) {
            return wait_ready(send(&bk_my::mysql_session_t::write, std::move(sql), kind, strict_store));
        }

        std::pmr::synchronized_pool_resource resource;
        casts_holder_t casts;
        fake_backend_t server;
        sched_holder_t sched{2};
        fake_mysql_t* raw{nullptr};
        std::unique_ptr<bk_my::mysql_session_t, actor_zeta::pmr::deleter_t> session{
            nullptr,
            actor_zeta::pmr::deleter_t{std::pmr::new_delete_resource()}};
    };

    struct ch_session_stack_t {
        explicit ch_session_stack_t(int number = 1)
            : casts(&resource)
            , server(backend_type_t::ClickHouse) {
            auto connector = std::make_unique<fake_ch_t>(server, number);
            raw = connector.get();
            session = actor_zeta::spawn<bk_ch::clickhouse_session_t>(&resource, "c", std::move(connector), &casts.registry);
        }
        ~ch_session_stack_t() {
            session->cancel();
            sched.stop();
        }

        template<typename Method, typename... Args>
        auto send(Method method, Args&&... args) {
            auto [needs_sched, future] = actor_zeta::send(session.get(),
                                                          method,
                                                          std::forward<Args>(args)...,
                                                          static_cast<bk::backend_actor_t*>(nullptr));
            if (needs_sched) {
                sched.pool->enqueue(session.get());
            }
            return std::move(future);
        }
        core::result_wrapper_t<bk::write_answer_t>
        write(std::string sql, bk::write_kind_t kind, qualified_name_t table = {}) {
            return wait_ready(send(&bk_ch::clickhouse_session_t::write, std::move(sql), kind, std::move(table)));
        }

        std::pmr::synchronized_pool_resource resource;
        casts_holder_t casts;
        fake_backend_t server;
        sched_holder_t sched{2};
        fake_ch_t* raw{nullptr};
        std::unique_ptr<bk_ch::clickhouse_session_t, actor_zeta::pmr::deleter_t> session{
            nullptr,
            actor_zeta::pmr::deleter_t{std::pmr::new_delete_resource()}};
    };

    using pg_pool_t = bk::backend_pool_t;
    using pg_actor_ptr = std::unique_ptr<bk::backend_actor_t, actor_zeta::pmr::deleter_t>;

    struct pool_fixture_t {
        explicit pool_fixture_t(int session_count)
            : server(backend_type_t::PostgreSQL)
            , sched(1)
            , pool(&resource, bk::backend_key_t{backend_type_t::PostgreSQL, "h", "5432", "u", "d"}, sched.pool.get()) {
            std::vector<bk::session_ptr> sessions;
            for (int i = 1; i <= session_count; ++i) {
                auto s = fake_pg_session(&resource, "a", server, i, &pool.casts());
                raw_sessions.push_back(static_cast<bk_pg::pg_session_t*>(s.get()));
                sessions.push_back(std::move(s));
            }
            pool.add_sessions(std::move(sessions));
        }

        pg_actor_ptr make_actor(std::string alias) {
            return actor_zeta::spawn<bk::backend_actor_t>(&resource,
                                                          bk::alias_t{std::move(alias), backend_type_t::PostgreSQL},
                                                          components::session::session_id_t{},
                                                          pool);
        }

        std::pmr::synchronized_pool_resource resource;
        fake_backend_t server;
        sched_holder_t sched;
        pg_pool_t pool;
        std::vector<bk_pg::pg_session_t*> raw_sessions;
    };

    constexpr bk::oid_t table_oid{100};

    struct actor_stack_t {
        explicit actor_stack_t(int sessions_count, std::size_t threads = 4)
            : server(backend_type_t::PostgreSQL)
            , sched(threads) {
            server.add_table({"shop",
                              "public",
                              "t",
                              {column("id", logical_type::BIGINT), column("note", logical_type::TEXT)},
                              {{std::int64_t{1}, std::string{"a"}}}});
            backend_pool = std::make_unique<pg_pool_t>(
                &resource,
                bk::backend_key_t{backend_type_t::PostgreSQL, "pg", "5432", "user", "shop"},
                sched.pool.get());
            std::vector<bk::session_ptr> sessions;
            for (int i = 0; i < sessions_count; ++i) {
                sessions.push_back(fake_pg_session(&resource, "pg", server, i + 1, &backend_pool->casts()));
            }
            backend_pool->add_sessions(std::move(sessions));
            actor = actor_zeta::spawn<bk::backend_actor_t>(&resource,
                                                           bk::alias_t{"pg", backend_type_t::PostgreSQL},
                                                           components::session::session_id_t::generate_uid(),
                                                           *backend_pool);
            REQUIRE_FALSE(actor->construction_error().contains_error());
            auto id = column("id", logical_type::BIGINT);
            auto note = column("note", logical_type::TEXT);
            actor->load_tables({bk::registered_table_t{table_oid,
                                                       qualified_name_t{core::connection_name_t{"pg"},
                                                                        core::dbname_t{"shop"},
                                                                        core::schema_t{"public"},
                                                                        core::relname_t{"t"}},
                                                       "public",
                                                       "t",
                                                       {bk::registered_column_t{bk::oid_t{1}, "id", id, "id"},
                                                        bk::registered_column_t{bk::oid_t{2}, "note", note, "note"}}}});
        }
        ~actor_stack_t() { shut_down(); }
        void shut_down() {
            if (actor) {
                backend_pool->cancel_all();
                sched.stop();
                actor.reset();
                backend_pool.reset();
            }
        }

        auto read_as(std::uint64_t txn,
                     std::uint64_t sub_id,
                     std::uint64_t command_id,
                     components::session::session_id_t session = {}) {
            components::table::transaction_data data{txn, 0};
            data.sub_id = sub_id;
            data.command_id = command_id;
            auto [needs_sched, future] = actor_zeta::send(actor.get(),
                                                          &bk::backend_actor_t::storage_fetch_next_batch,
                                                          components::execution_context_t{.session = session, .txn = data},
                                                          table_oid,
                                                          std::uint64_t{0},
                                                          std::int64_t{-1},
                                                          std::vector<size_t>{});
            std::ignore = needs_sched;
            return std::move(future);
        }
        auto read(std::uint64_t txn, bool block, components::session::session_id_t session = {}) {
            return read_as(txn, 0, block ? 1 : 0, session);
        }
        void end_session(const components::session::session_id_t& session) {
            auto future = actor->send_end_session(session);
            wait_ready(std::move(future));
        }
        void abort(std::uint64_t txn) { CHECK_FALSE(undo(txn, {}).contains_error()); }
        core::error_t undo(std::uint64_t txn, components::table::revert_from_t from) {
            components::execution_context_t ctx;
            ctx.txn = components::table::transaction_data{txn, 0};
            auto [needs_sched, future] = actor_zeta::send(actor.get(),
                                                          &bk::backend_actor_t::abort_transaction,
                                                          ctx,
                                                          from,
                                                          std::pmr::set<bk::oid_t>{&resource});
            std::ignore = needs_sched;
            return wait_ready(std::move(future));
        }
        void release(std::uint64_t txn) {
            components::execution_context_t ctx;
            ctx.txn = components::table::transaction_data{txn, 0};
            auto [needs_sched, future] = actor_zeta::send(actor.get(),
                                                          &bk::backend_actor_t::storage_release_prepared,
                                                          ctx,
                                                          std::pmr::set<bk::oid_t>{&resource});
            std::ignore = needs_sched;
            wait_ready(std::move(future));
        }

        std::pmr::synchronized_pool_resource resource;
        fake_backend_t server;
        sched_holder_t sched;
        std::unique_ptr<pg_pool_t> backend_pool;
        pg_actor_ptr actor{nullptr, actor_zeta::pmr::deleter_t{std::pmr::new_delete_resource()}};
    };

    bool answered_rows(const core::result_wrapper_t<services::disk::fetch_batch_t>& page) {
        return !page.has_error() && page.value().batch && page.value().batch->size() == 1;
    }
} // namespace

// ── transaction statements per dialect ───────────────────────────────────────

TEST_CASE("transaction statements: each step in each dialect") {
    SECTION("PostgreSQL") {
        pg_session_stack_t stack;
        REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::rollback_to_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::release_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::commit).contains_error());
        CHECK(stack.server.log() == std::vector<std::string>{"begin",
                                                             "savepoint s1",
                                                             "rollback_to_savepoint s1",
                                                             "release_savepoint s1",
                                                             "commit"});
        CHECK(stack.step(transaction_step_t::savepoint, "").type == core::error_code_t::invalid_parameter);
        CHECK_FALSE(stack.step(transaction_step_t::unpin).contains_error());
    }
    SECTION("MySQL") {
        mysql_session_stack_t stack;
        REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::rollback_to_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::release_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::commit).contains_error());
        CHECK(stack.server.log() == std::vector<std::string>{"begin",
                                                             "savepoint s1",
                                                             "rollback_to_savepoint s1",
                                                             "release_savepoint s1",
                                                             "commit"});
        CHECK(stack.step(transaction_step_t::rollback_to_savepoint, "").type == core::error_code_t::invalid_parameter);
        CHECK_FALSE(stack.step(transaction_step_t::unpin).contains_error());
    }
    SECTION("ClickHouse") {
        std::pmr::synchronized_pool_resource resource;
        fake_backend_t server(backend_type_t::ClickHouse);
        sched_holder_t sched{1};
        bk::backend_pool_t pool(
            &resource,
            bk::backend_key_t{backend_type_t::ClickHouse, "ch", "9000", "u", "d"},
            sched.pool.get());
        std::vector<bk::session_ptr> sessions;
        sessions.push_back(fake_ch_session(&resource, "ch", server, 1, &pool.casts()));
        pool.add_sessions(std::move(sessions));
        auto actor = actor_zeta::spawn<bk::backend_actor_t>(&resource,
                                                            bk::alias_t{"ch", backend_type_t::ClickHouse},
                                                            components::session::session_id_t{},
                                                            pool);
        CHECK_FALSE(wait_ready(pool.step_on_slot(bk::slot_id_t{0}, actor.get(), transaction_step_t::unpin, ""))
                        .contains_error());
        for (auto st : {transaction_step_t::begin,
                        transaction_step_t::commit,
                        transaction_step_t::rollback,
                        transaction_step_t::savepoint,
                        transaction_step_t::rollback_to_savepoint,
                        transaction_step_t::release_savepoint}) {
            CHECK(wait_ready(pool.step_on_slot(bk::slot_id_t{0}, actor.get(), st, "s")).type ==
                  core::error_code_t::unimplemented_yet);
        }
        actor.reset();
        pool.cancel_all();
        sched.stop();
    }
}

TEST_CASE("mysql_update_rows_matched: the first of the three numbers whatever the language") {
    using bk_my::mysql_update_rows_matched;
    CHECK(mysql_update_rows_matched("Rows matched: 3  Changed: 1  Warnings: 0") == std::optional<std::uint64_t>{3});
    CHECK(mysql_update_rows_matched("Rows matched: 0  Changed: 0  Warnings: 0") == std::optional<std::uint64_t>{0});
    CHECK(mysql_update_rows_matched("Datensätze gefunden: 12  Geändert: 0  Warnungen: 0") ==
          std::optional<std::uint64_t>{12});
    CHECK(mysql_update_rows_matched("Записей найдено: 2  Изменено: 2  Предупреждений: 0") ==
          std::optional<std::uint64_t>{2});
    CHECK(mysql_update_rows_matched("Rows matched: 18446744073709551615  Changed: 0  Warnings: 0") ==
          std::optional<std::uint64_t>{18446744073709551615ULL});
    CHECK_FALSE(mysql_update_rows_matched("").has_value());
    CHECK_FALSE(mysql_update_rows_matched("Rows matched: 1  Changed: 1").has_value());
    CHECK_FALSE(mysql_update_rows_matched("Records: 1  Duplicates: 0  Warnings: 0  Extra: 4").has_value());
    CHECK_FALSE(mysql_update_rows_matched("Rows matched: 99999999999999999999  Changed: 0  Warnings: 0").has_value());
}

// ── single session ───────────────────────────────────────────────────────────

TEST_CASE("session: BEGIN, SAVEPOINT and ROLLBACK TO in each dialect, on its own connection") {
    SECTION("PostgreSQL") {
        pg_session_stack_t stack;
        REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::rollback_to_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::release_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::commit).contains_error());
        CHECK(stack.server.log() == std::vector<std::string>{"begin",
                                                             "savepoint s1",
                                                             "rollback_to_savepoint s1",
                                                             "release_savepoint s1",
                                                             "commit"});
        CHECK(stack.step(transaction_step_t::savepoint).type == core::error_code_t::invalid_parameter);
    }
    SECTION("MySQL") {
        mysql_session_stack_t stack;
        REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::rollback_to_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::release_savepoint, "s1").contains_error());
        REQUIRE_FALSE(stack.step(transaction_step_t::commit).contains_error());
        CHECK(stack.server.log() == std::vector<std::string>{"begin",
                                                             "savepoint s1",
                                                             "rollback_to_savepoint s1",
                                                             "release_savepoint s1",
                                                             "commit"});
        CHECK(stack.step(transaction_step_t::savepoint).type == core::error_code_t::invalid_parameter);
    }
}

TEST_CASE("session: a failed COMMIT replaces the session: close, then reconnect") {
    pg_session_stack_t stack;
    REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
    stack.server.fail_commits(true);
    CHECK(stack.step(transaction_step_t::commit).type == core::error_code_t::io_error);
    CHECK(stack.raw->closes.load() == 1);
    CHECK(stack.raw->reconnects.load() == 1);
    stack.server.fail_commits(false);
    REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
    REQUIRE_FALSE(stack.step(transaction_step_t::commit).contains_error());
    CHECK(stack.raw->closes.load() == 1);
}

TEST_CASE("session: unpin after BEGIN rolls back and answers invalid_parameter, a reader's unpin runs nothing") {
    mysql_session_stack_t stack;
    REQUIRE_FALSE(stack.step(transaction_step_t::unpin).contains_error());
    CHECK(stack.server.log().empty());
    REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
    CHECK(stack.step(transaction_step_t::unpin).type == core::error_code_t::invalid_parameter);
    CHECK(stack.server.log() == std::vector<std::string>{"begin", "rollback"});
    REQUIRE_FALSE(stack.step(transaction_step_t::unpin).contains_error());
}

TEST_CASE("actor: ClickHouse has no transactions, unpin is the one step it answers") {
    std::pmr::synchronized_pool_resource resource;
    fake_backend_t server(backend_type_t::ClickHouse);
    sched_holder_t sched{1};
    bk::backend_pool_t pool(
        &resource,
        bk::backend_key_t{backend_type_t::ClickHouse, "ch", "9000", "u", "d"},
        sched.pool.get());
    std::vector<bk::session_ptr> sessions;
    sessions.push_back(fake_ch_session(&resource, "ch", server, 1, &pool.casts()));
    pool.add_sessions(std::move(sessions));
    auto actor = actor_zeta::spawn<bk::backend_actor_t>(&resource,
                                                        bk::alias_t{"ch", backend_type_t::ClickHouse},
                                                        components::session::session_id_t{},
                                                        pool);
    CHECK_FALSE(
        wait_ready(pool.step_on_slot(bk::slot_id_t{0}, actor.get(), transaction_step_t::unpin, "")).contains_error());
    for (auto st : {transaction_step_t::begin,
                    transaction_step_t::commit,
                    transaction_step_t::rollback,
                    transaction_step_t::savepoint,
                    transaction_step_t::rollback_to_savepoint,
                    transaction_step_t::release_savepoint}) {
        CHECK(wait_ready(pool.step_on_slot(bk::slot_id_t{0}, actor.get(), st, "s1")).type ==
              core::error_code_t::unimplemented_yet);
    }
    CHECK(server.log().empty());
    actor.reset();
    pool.cancel_all();
    sched.stop();
}

TEST_CASE("session: a read answers the rows of its statement, a write the backend's count") {
    pg_session_stack_t stack;
    stack.server.add_table({"shop",
                            "public",
                            "t",
                            {column("id", logical_type::BIGINT), column("note", logical_type::TEXT)},
                            {{std::int64_t{1}, std::string{"a"}}, {std::int64_t{2}, std::string{"b"}}}});
    auto rows = stack.read(R"(SELECT "note" FROM "public"."t")");
    REQUIRE_FALSE(rows.has_error());
    REQUIRE(rows.value().size() == 1);
    CHECK(rows.value().front().size() == 2);
    CHECK(rows.value().front().column_count() == 1);
    auto written = stack.write(R"(INSERT INTO "public"."t" VALUES (3, 'c'), (4, 'd'))");
    REQUIRE_FALSE(written.has_error());
    CHECK(written.value().count == 2);
}

TEST_CASE("session: a MySQL INSERT answers its generated id") {
    mysql_session_stack_t stack;
    REQUIRE_FALSE(stack.session->connect().contains_error());
    auto none = stack.write("INSERT INTO `bill`.`t` (`a`) VALUES (1)", bk::write_kind_t::insert);
    REQUIRE_FALSE(none.has_error());
    CHECK(none.value().count == 1);
    CHECK(none.value().generated_id == 0);
    stack.server.set_next_insert_id(41);
    auto two = stack.write("INSERT INTO `bill`.`t` (`a`) VALUES (1), (2)", bk::write_kind_t::insert);
    REQUIRE_FALSE(two.has_error());
    CHECK(two.value().count == 2);
    CHECK(two.value().generated_id == 41);
    auto three = stack.write("INSERT INTO `bill`.`t` (`a`) VALUES (3)", bk::write_kind_t::insert);
    REQUIRE_FALSE(three.has_error());
    CHECK(three.value().generated_id == 43);
    auto del = stack.write("DELETE FROM `bill`.`t`", bk::write_kind_t::delete_);
    REQUIRE_FALSE(del.has_error());
    CHECK(del.value().generated_id == 0);

    pg_session_stack_t pg;
    pg.server.set_next_insert_id(7);
    auto pg_written = pg.write(R"(INSERT INTO "public"."t" ("a") VALUES (1))");
    REQUIRE_FALSE(pg_written.has_error());
    CHECK(pg_written.value().count == 1);
    CHECK(pg_written.value().generated_id == 0);
}

TEST_CASE("session: a MySQL discovery reads the server's listing and probes") {
    mysql_session_stack_t stack;
    stack.server.add_table(
        {"Bill", "", "Orders", {column("id", logical_type::BIGINT), column("Note", logical_type::TEXT)}, {}});
    auto reply = wait_ready(stack.send(
        &bk_my::mysql_session_t::discover,
        qualified_name_t{core::connection_name_t{"my"}, core::dbname_t{"Bill"}, core::schema_t{}, core::relname_t{}}));
    INFO((reply.has_error() ? std::string{reply.error().what} : std::string{}));
    REQUIRE_FALSE(reply.has_error());
    REQUIRE(reply.value().size() == 1);
    const auto& table = reply.value().front();
    CHECK(table.name.collection.t == "Orders");
    REQUIRE(table.schema.child_types().size() == 2);
    CHECK(table.schema.child_types()[0].type() == logical_type::BIGINT);
    CHECK(table.schema.child_types()[1].alias() == "Note");
}

TEST_CASE("session: a write relying on a strict sql_mode runs only on a strict MySQL session") {
    const std::string update = "UPDATE `bill`.`orders` SET `a` = (`a` + 1);";
    SECTION("not strict: refused with nothing sent, a write not relying on it runs") {
        mysql_session_stack_t stack;
        stack.server.set_sql_mode("NO_ENGINE_SUBSTITUTION");
        REQUIRE_FALSE(stack.session->connect().contains_error());
        stack.server.clear();
        auto refused = stack.write(update, bk::write_kind_t::update, true);
        REQUIRE(refused.has_error());
        CHECK(refused.error().type == core::error_code_t::unimplemented_yet);
        CHECK(std::string{refused.error().what}.find("strict sql_mode") != std::string::npos);
        CHECK(stack.server.log().empty());
        CHECK_FALSE(stack.write(update, bk::write_kind_t::update, false).has_error());
        CHECK(stack.server.log().size() == 1);
    }
    for (const char* mode : {"STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION", "STRICT_ALL_TABLES"}) {
        DYNAMIC_SECTION("strict: " << mode) {
            mysql_session_stack_t stack;
            stack.server.set_sql_mode(mode);
            REQUIRE_FALSE(stack.session->connect().contains_error());
            stack.server.clear();
            CHECK_FALSE(stack.write(update, bk::write_kind_t::update, true).has_error());
            CHECK(stack.server.log() == std::vector<std::string>{"write " + update});
        }
    }
}

TEST_CASE("session: cancel ends a statement the backend never answers and refuses the next one") {
    pg_session_stack_t stack;
    stack.server.block_reads(true);
    auto hanging = stack.send(&bk_pg::pg_session_t::read,
                              std::string{R"(SELECT "id" FROM "public"."t")"},
                              std::vector<components::types::complex_logical_type>{},
                              core::date::time_zone_t{},
                              true,
                              std::uint64_t{1});
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (stack.server.hanging() == 0) {
        REQUIRE(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    stack.session->cancel();
    auto answered = wait_ready(std::move(hanging));
    REQUIRE(answered.has_error());
    CHECK(answered.error().type == core::error_code_t::io_error);
    stack.server.block_reads(false);
    auto refused = stack.read(R"(SELECT "id" FROM "public"."t")");
    REQUIRE(refused.has_error());
    CHECK(refused.error().type == core::error_code_t::io_error);
}

// ── actor and pooled sessions ────────────────────────────────────────────────

TEST_CASE("actor: a transaction holds one session until it ends, another takes the next, a third waits") {
    actor_stack_t stack(2);
    stack.actor->set_checkout_timeout(std::chrono::milliseconds(200));
    CHECK(answered_rows(wait_ready(stack.read(1, true))));
    CHECK(stack.actor->pinned() == 1);
    CHECK(answered_rows(wait_ready(stack.read(2, true))));
    CHECK(stack.actor->pinned() == 2);
    CHECK(answered_rows(wait_ready(stack.read(1, true))));
    CHECK(answered_rows(wait_ready(stack.read(2, true))));
    std::vector<int> on;
    const auto log = stack.server.log();
    const auto all = stack.server.connections();
    for (std::size_t i = 0; i < log.size(); ++i) {
        if (log[i].rfind("scan ", 0) == 0) {
            on.push_back(all[i]);
        }
    }
    REQUIRE(on.size() == 4);
    CHECK(on[0] == on[2]);
    CHECK(on[1] == on[3]);
    CHECK(on[0] != on[1]);
    auto refused = wait_ready(stack.read(3, true));
    REQUIRE(refused.has_error());
    CHECK(refused.error().type == core::error_code_t::io_error);
    stack.release(1);
    CHECK(stack.actor->pinned() == 1);
    CHECK(answered_rows(wait_ready(stack.read_as(3, 0, 2))));
    CHECK(stack.actor->pinned() == 2);
    stack.release(2);
    stack.release(3);
    CHECK(answered_rows(wait_ready(stack.read(4, false))));
    CHECK(stack.actor->pinned() == 0);
}

TEST_CASE("actor: with its one session busy, statements wait in the queue and run one after another") {
    actor_stack_t stack(1);
    stack.server.answer_later(std::chrono::milliseconds(50));
    std::vector<actor_zeta::unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>> futures;
    for (std::uint64_t txn = 1; txn <= 4; ++txn) {
        futures.push_back(stack.read(txn, false));
    }
    for (auto& future : futures) {
        CHECK(answered_rows(wait_ready(std::move(future))));
    }
    const auto on = stack.server.connections();
    REQUIRE(on.size() == 4);
    for (auto connection : on) {
        CHECK(connection == on.front());
    }
}

TEST_CASE("actor: the shutdown answers a statement the backend never answers, then the pool stops") {
    actor_stack_t stack(2, 2);
    stack.server.block_reads(true);
    auto hanging = stack.read(1, false);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (stack.server.hanging() == 0) {
        REQUIRE(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const auto started = std::chrono::steady_clock::now();
    stack.backend_pool->cancel_all();
    auto answered = wait_ready(std::move(hanging));
    REQUIRE(answered.has_error());
    CHECK(answered.error().type == core::error_code_t::io_error);
    stack.shut_down();
    CHECK(std::chrono::steady_clock::now() - started < std::chrono::seconds(5));
}

TEST_CASE("actor: four open blocks on four sessions do not wait for each other, a fifth waits for one") {
    actor_stack_t stack(4);
    stack.actor->set_checkout_timeout(std::chrono::milliseconds(200));
    for (std::uint64_t txn = 1; txn <= 4; ++txn) {
        CHECK(answered_rows(wait_ready(stack.read(txn, true))));
    }
    CHECK(stack.actor->pinned() == 4);
    auto on = stack.server.connections();
    const auto log = stack.server.log();
    REQUIRE(log.size() == 8);
    for (std::size_t i = 0; i < 8; i += 2) {
        CHECK(log[i] == "begin");
        CHECK(log[i + 1].ends_with("@txn"));
        CHECK(on[i] == on[i + 1]);
    }
    CHECK(std::set<int>{on.begin(), on.end()}.size() == 4);
    for (std::uint64_t txn = 1; txn <= 4; ++txn) {
        CHECK(answered_rows(wait_ready(stack.read(txn, true))));
    }
    auto refused = wait_ready(stack.read(5, true));
    REQUIRE(refused.has_error());
    CHECK(refused.error().type == core::error_code_t::io_error);
    stack.release(2);
    CHECK(answered_rows(wait_ready(stack.read_as(5, 0, 2))));
    CHECK(stack.actor->pinned() == 4);
}

TEST_CASE("actor: a statement waiting for its own transaction's session waits past the checkout timeout") {
    actor_stack_t stack(1);
    stack.actor->set_checkout_timeout(std::chrono::milliseconds(100));
    stack.server.answer_later(std::chrono::milliseconds(400));
    auto first = stack.read(1, true);
    auto second = stack.read(1, true);
    CHECK(answered_rows(wait_ready(std::move(first))));
    CHECK(answered_rows(wait_ready(std::move(second))));
    stack.release(1);
    CHECK(stack.actor->pinned() == 0);
}

TEST_CASE("actor: a closed connection's block ends on its session at once and its waiting statement leaves the queue") {
    actor_stack_t stack(2);
    stack.actor->set_checkout_timeout(std::chrono::seconds(30));
    using session_id = components::session::session_id_t;
    const session_id s1, s2, s3, s4;
    CHECK(answered_rows(wait_ready(stack.read(1, true, s1))));
    CHECK(answered_rows(wait_ready(stack.read(2, true, s2))));
    REQUIRE(stack.actor->pinned() == 2);
    auto third = stack.read(3, true, s3);
    auto fourth = stack.read(4, true, s4);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (stack.actor->waiting() < 2) {
        REQUIRE(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    stack.end_session(s1);
    CHECK(answered_rows(wait_ready(std::move(third))));
    stack.end_session(s4);
    auto refused = wait_ready(std::move(fourth));
    REQUIRE(refused.has_error());
    CHECK(refused.error().type == core::error_code_t::connection_closed);
    CHECK(stack.actor->waiting() == 0);
    stack.abort(1);
    stack.abort(4);
    stack.end_session(s2);
    stack.end_session(s3);
    CHECK(stack.actor->pinned() == 0);
    std::map<int, int> open;
    const auto log = stack.server.log();
    const auto on = stack.server.connections();
    int begins = 0;
    for (std::size_t i = 0; i < log.size(); ++i) {
        if (log[i] == "begin") {
            ++begins;
            ++open[on[i]];
        } else if (log[i] == "rollback" || log[i] == "commit") {
            --open[on[i]];
        }
    }
    CHECK(begins == 3);
    for (const auto& [connection, count] : open) {
        INFO("connection " << connection);
        CHECK(count == 0);
    }
    auto late = wait_ready(stack.read(2, true, s2));
    REQUIRE(late.has_error());
    CHECK(late.error().type == core::error_code_t::connection_closed);
    CHECK(answered_rows(wait_ready(stack.read(5, true))));
    CHECK(stack.actor->pinned() == 1);
}

TEST_CASE("actor: the undo of one statement never takes the block's earlier statements with it") {
    actor_stack_t stack(1);
    const auto count = [&](const std::string& step) {
        const auto log = stack.server.log();
        return std::count(log.begin(), log.end(), step);
    };
    SECTION("the statement the backend transaction began with: ROLLBACK, its session is free") {
        CHECK(answered_rows(wait_ready(stack.read_as(1, 0, 3))));
        CHECK(stack.actor->pinned() == 1);
        CHECK_FALSE(stack.undo(1, {0, 3}).contains_error());
        CHECK(count("rollback") == 1);
        CHECK(stack.actor->pinned() == 0);
    }
    SECTION("a later statement of the same level: refused, the transaction stands until its ROLLBACK") {
        CHECK(answered_rows(wait_ready(stack.read_as(1, 0, 3))));
        CHECK(answered_rows(wait_ready(stack.read_as(1, 0, 4))));
        CHECK(stack.undo(1, {0, 4}).type == core::error_code_t::unimplemented_yet);
        CHECK(count("rollback") == 0);
        CHECK(stack.actor->pinned() == 1);
        stack.abort(1);
        CHECK(count("rollback") == 1);
        CHECK(stack.actor->pinned() == 0);
    }
    SECTION("the first statement of a savepoint level: ROLLBACK TO that savepoint") {
        CHECK(answered_rows(wait_ready(stack.read_as(1, 0, 3))));
        CHECK(answered_rows(wait_ready(stack.read_as(1, 1, 5))));
        CHECK_FALSE(stack.undo(1, {0, 5}).contains_error());
        CHECK(count("rollback_to_savepoint s1") == 1);
        CHECK(count("rollback") == 0);
        CHECK(stack.actor->pinned() == 1);
        stack.abort(1);
    }
    SECTION("ROLLBACK TO a savepoint goes back to the oldest level it covers") {
        CHECK(answered_rows(wait_ready(stack.read_as(1, 0, 3))));
        CHECK(answered_rows(wait_ready(stack.read_as(1, 1, 5))));
        CHECK(answered_rows(wait_ready(stack.read_as(1, 2, 7))));
        CHECK_FALSE(stack.undo(1, {1, 0}).contains_error());
        CHECK(count("rollback_to_savepoint s1") == 1);
        CHECK(count("rollback_to_savepoint s2") == 0);
        stack.abort(1);
    }
}

// otterbrix prepares a backend and may still abort it (its own commit marker failed).
TEST_CASE("actor: an abort after the prepare undoes a CREATE and reports a COMMIT") {
    const auto prepare = [](bk::backend_actor_t& actor, std::pmr::memory_resource* resource) {
        components::execution_context_t ctx;
        ctx.txn = components::table::transaction_data{1, 0};
        auto [needs_sched, future] = actor_zeta::send(&actor,
                                                      &bk::backend_actor_t::storage_prepare,
                                                      ctx,
                                                      std::pmr::set<bk::oid_t>{resource});
        std::ignore = needs_sched;
        return wait_ready(std::move(future));
    };
    const auto logged = [](const fake_backend_t& server, std::string_view text) {
        const auto log = server.log();
        return std::count_if(log.begin(), log.end(), [&](const std::string& line) {
            return line.find(text) != std::string::npos;
        });
    };
    SECTION("PostgreSQL committed its part: the abort says so, nothing is rolled back") {
        actor_stack_t stack(1);
        CHECK(answered_rows(wait_ready(stack.read(1, true))));
        CHECK_FALSE(prepare(*stack.actor, &stack.resource).contains_error());
        CHECK(logged(stack.server, "commit") == 1);
        CHECK(stack.undo(1, {}).type == core::error_code_t::transaction_finalized);
        CHECK(logged(stack.server, "rollback") == 0);
        CHECK(stack.actor->pinned() == 0);
        CHECK_FALSE(stack.undo(1, {}).contains_error());
    }
    SECTION("a MySQL CREATE is dropped again") {
        std::pmr::synchronized_pool_resource resource;
        fake_backend_t server(backend_type_t::MySQL);
        sched_holder_t sched(2);
        bk::backend_pool_t pool(&resource,
                                bk::backend_key_t{backend_type_t::MySQL, "h", "3306", "u", "d"},
                                sched.pool.get());
        std::vector<bk::session_ptr> sessions;
        sessions.push_back(fake_mysql_session(&resource, "my", server, 1, &pool.casts()));
        pool.add_sessions(std::move(sessions));
        auto actor = actor_zeta::spawn<bk::backend_actor_t>(&resource,
                                                            bk::alias_t{"my", backend_type_t::MySQL},
                                                            components::session::session_id_t::generate_uid(),
                                                            pool);
        components::execution_context_t ctx;
        ctx.txn = components::table::transaction_data{1, 0};
        std::vector<components::table::column_definition_t> columns;
        columns.emplace_back("id", column("id", logical_type::BIGINT));
        auto created = wait_ready(actor_zeta::send(actor.get(),
                                                   &bk::backend_actor_t::create_storage_disk,
                                                   ctx,
                                                   table_oid,
                                                   bk::oid_t{1},
                                                   qualified_name_t{core::connection_name_t{"my"},
                                                                    core::dbname_t{"def"},
                                                                    core::schema_t{"d"},
                                                                    core::relname_t{"made"}},
                                                   std::move(columns),
                                                   false)
                                      .second);
        CHECK_FALSE(created.has_error());
        CHECK_FALSE(prepare(*actor, &resource).contains_error());
        CHECK(logged(server, "DROP TABLE") == 0);
        auto undone = wait_ready(actor_zeta::send(actor.get(),
                                                  &bk::backend_actor_t::abort_transaction,
                                                  ctx,
                                                  components::table::revert_from_t{},
                                                  std::pmr::set<bk::oid_t>{&resource})
                                     .second);
        CHECK_FALSE(undone.contains_error());
        CHECK(logged(server, "CREATE TABLE") == 1);
        CHECK(logged(server, "DROP TABLE") == 1);
        pool.cancel_all();
        sched.stop();
        actor.reset();
    }
}

TEST_CASE("pg_commit_rolled_back: the tag a COMMIT of an aborted transaction answers") {
    CHECK(bk_pg::pg_commit_rolled_back("ROLLBACK"));
    CHECK_FALSE(bk_pg::pg_commit_rolled_back("COMMIT"));
    CHECK_FALSE(bk_pg::pg_commit_rolled_back(""));
}

TEST_CASE("session: a failed statement breaks a PostgreSQL transaction until a ROLLBACK TO a savepoint before it") {
    pg_session_stack_t stack;
    stack.server.add_table({"shop", "public", "t", {column("id", logical_type::BIGINT)}, {{std::int64_t{1}}}});
    stack.server.fail_statements("broken", core::error_code_t::internal_error);
    REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
    REQUIRE_FALSE(stack.step(transaction_step_t::savepoint, "s1").contains_error());
    CHECK(stack.read("SELECT broken").has_error());
    CHECK(stack.read(R"(SELECT "id" FROM "public"."t")").error().type == core::error_code_t::transaction_finalized);
    CHECK(stack.step(transaction_step_t::savepoint, "s2").type == core::error_code_t::transaction_finalized);
    REQUIRE_FALSE(stack.step(transaction_step_t::rollback_to_savepoint, "s1").contains_error());
    CHECK_FALSE(stack.read(R"(SELECT "id" FROM "public"."t")").has_error());
    REQUIRE_FALSE(stack.step(transaction_step_t::commit).contains_error());
    REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
    CHECK(stack.read("SELECT broken").has_error());
    stack.server.clear();
    CHECK(stack.step(transaction_step_t::commit).type == core::error_code_t::transaction_finalized);
    CHECK(stack.server.log() == std::vector<std::string>{"rollback"});
}

TEST_CASE("session: a MySQL deadlock ends the transaction and its COMMIT is refused") {
    mysql_session_stack_t stack;
    stack.server.fail_statements("dead", core::error_code_t::write_conflict);
    REQUIRE_FALSE(stack.step(transaction_step_t::begin).contains_error());
    REQUIRE_FALSE(stack.write("INSERT ok").has_error());
    REQUIRE_FALSE(stack.step(transaction_step_t::savepoint, "s1").contains_error());
    CHECK(stack.write("INSERT dead").error().type == core::error_code_t::write_conflict);
    CHECK(stack.step(transaction_step_t::rollback_to_savepoint, "s1").type ==
          core::error_code_t::transaction_finalized);
    CHECK(stack.write("INSERT later").error().type == core::error_code_t::transaction_finalized);
    CHECK(stack.step(transaction_step_t::commit).type == core::error_code_t::transaction_finalized);
    const auto log = stack.server.log();
    CHECK(std::find(log.begin(), log.end(), "commit") == log.end());
    CHECK(
        std::none_of(log.begin(), log.end(), [](const auto& line) { return line.find("later") != std::string::npos; }));
}

TEST_CASE("ch_failed_mutations: the mutations ClickHouse names in a failed synchronous mutation") {
    using ids_t = std::vector<std::string>;
    CHECK(bk_ch::failed_mutations("Code: 341. DB::Exception: Exception happened during execution of mutation "
                                  "'mutation_4.txt' with part 'all_1_1_0' reason: 'Code: 70. DB::Exception: Value in "
                                  "column Int64 cannot be safely converted into type Int32'.") ==
          ids_t{"mutation_4.txt"});
    CHECK(bk_ch::failed_mutations("Exception happened during execution of mutations 'mutation_2.txt, mutation_3.txt' "
                                  "with part 'all_1_1_0' reason: 'Code: 153. Division by zero'") ==
          ids_t{"mutation_2.txt", "mutation_3.txt"});
    CHECK(bk_ch::failed_mutations("Exception happened during execution of mutation '0000000005' with part "
                                  "'all_0_0_0_4' reason: 'x'") == ids_t{"0000000005"});
    CHECK(bk_ch::failed_mutations("Code: 47. DB::Exception: Missing columns: 'nope'").empty());
    CHECK(bk_ch::failed_mutations("Code: 341. DB::Exception: Mutation mutation_4.txt was killed").empty());
    CHECK(bk_ch::failed_mutations("Exception happened during execution of mutation 'mutation_4.txt").empty());
    CHECK(bk_ch::failed_mutations("Exception happened during execution of mutation '' with part 'p'").empty());
}

TEST_CASE("session: a failed ClickHouse mutation is killed and the statement answers its own error") {
    const std::string update =
        "ALTER TABLE `chdb`.`pc` UPDATE `i` = accurateCast((`i` * 3000000000), 'Nullable(Int32)') WHERE 1 "
        "SETTINGS mutations_sync = 2;";
    const std::string reason = "Code: 341. DB::Exception: Exception happened during execution of mutation "
                               "'mutation_4.txt' with part 'all_1_1_0' reason: 'Code: 70. DB::Exception: Value in "
                               "column Int64 cannot be safely converted into type Int32'";
    const std::string kill =
        "exec KILL MUTATION WHERE database = 'chdb' AND table = 'pc' AND mutation_id = 'mutation_4.txt'";
    const qualified_name_t table{core::dbname_t{"chdb"}, core::schema_t{}, core::relname_t{"pc"}};
    SECTION("the mutation named is killed, the answer is the mutation's error") {
        ch_session_stack_t stack;
        stack.server.fail_statements("ALTER TABLE", core::error_code_t::internal_error, reason);
        auto written = stack.write(update, bk::write_kind_t::update, table);
        REQUIRE(written.has_error());
        CHECK(written.error().type == core::error_code_t::internal_error);
        CHECK(std::string{written.error().what} == "fake backend: refused " + update + ": " + reason);
        CHECK(stack.server.log() == std::vector<std::string>{"write " + update, kill});
    }
    SECTION("a lightweight DELETE that failed: the same") {
        ch_session_stack_t stack;
        const std::string remove = "DELETE FROM `chdb`.`pc` WHERE (intDiv(`i`, 0) = 1);";
        stack.server.fail_statements("DELETE FROM", core::error_code_t::internal_error, reason);
        CHECK(stack.write(remove, bk::write_kind_t::delete_, table).has_error());
        CHECK(stack.server.log() == std::vector<std::string>{"write " + remove, kill});
    }
    SECTION("a KILL that failed: both errors in the answer") {
        ch_session_stack_t stack;
        stack.server.fail_statements("ALTER TABLE", core::error_code_t::internal_error, reason);
        stack.server.fail_statements("KILL MUTATION", core::error_code_t::io_error, "connection lost");
        auto written = stack.write(update, bk::write_kind_t::update, table);
        REQUIRE(written.has_error());
        CHECK(written.error().type == core::error_code_t::internal_error);
        const std::string what{written.error().what};
        CHECK(what.rfind("fake backend: refused " + update + ": " + reason, 0) == 0);
        CHECK(what.find("the failed mutation mutation_4.txt was not killed") != std::string::npos);
        CHECK(what.find("connection lost") != std::string::npos);
    }
    SECTION("several mutations named together: none is killed, the answer says so") {
        ch_session_stack_t stack;
        stack.server.fail_statements("ALTER TABLE",
                                     core::error_code_t::internal_error,
                                     "Exception happened during execution of mutations 'mutation_2.txt, "
                                     "mutation_3.txt' with part 'all_1_1_0' reason: 'x'");
        auto written = stack.write(update, bk::write_kind_t::update, table);
        REQUIRE(written.has_error());
        CHECK(std::string{written.error().what}.find("mutation_2.txt, mutation_3.txt as failed together") !=
              std::string::npos);
        CHECK(stack.server.log() == std::vector<std::string>{"write " + update});
    }
    SECTION("a refusal naming no mutation, the statement's own literal, an INSERT: nothing killed") {
        ch_session_stack_t stack;
        stack.server.fail_statements("ALTER TABLE", core::error_code_t::undefined_column, "Missing columns: 'nope'");
        CHECK(stack.write(update, bk::write_kind_t::update, table).has_error());
        const std::string literal = "ALTER TABLE `chdb`.`pc` UPDATE `s` = 'Exception happened during execution of "
                                    "mutation ''m'' with part ''p''' WHERE 1 SETTINGS mutations_sync = 2;";
        CHECK(stack.write(literal, bk::write_kind_t::update, table).has_error());
        stack.server.fail_statements("INSERT", core::error_code_t::internal_error, reason);
        const std::string insert = "INSERT INTO `chdb`.`pc` (`i`) VALUES (1);";
        CHECK(stack.write(insert, bk::write_kind_t::insert, table).has_error());
        CHECK(stack.server.log() == std::vector<std::string>{"write " + update, "write " + literal, "write " + insert});
    }
}

TEST_CASE("pool: drop_owner frees both busy unpinned leases and idle pinned slots") {
    pool_fixture_t fix(2);
    auto actor_a = fix.make_actor("a");
    auto actor_b = fix.make_actor("b");
    auto* raw_a = actor_a.get();
    const components::session::session_id_t session;

    auto s1 = wait_ready(fix.pool.acquire(bk::lease_request_t{
        .owner = actor_a.get(),
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    }));
    REQUIRE_FALSE(s1.has_error());
    auto s2 = wait_ready(fix.pool.acquire(bk::lease_request_t{
        .owner = actor_a.get(),
        .transaction = std::uint64_t{1},
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    }));
    REQUIRE_FALSE(s2.has_error());
    fix.pool.release(s2.value(), false);
    REQUIRE(fix.pool.pinned_by(raw_a) == 1);

    actor_a.reset();
    CHECK(fix.pool.pinned_by(raw_a) == 0);

    auto b1_fut = fix.pool.acquire(bk::lease_request_t{
        .owner = actor_b.get(),
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "b",
    });
    auto b2_fut = fix.pool.acquire(bk::lease_request_t{
        .owner = actor_b.get(),
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "b",
    });
    REQUIRE(b1_fut.is_ready());
    REQUIRE(b2_fut.is_ready());
    auto b1 = std::move(b1_fut).take_ready();
    auto b2 = std::move(b2_fut).take_ready();
    REQUIRE_FALSE(b1.has_error());
    REQUIRE_FALSE(b2.has_error());
    CHECK(b1.value() != b2.value());

    fix.pool.release(b1.value(), false);
    fix.pool.release(b2.value(), false);
}

TEST_CASE("pool: a waiter for a transaction whose pin vanished answers connection_closed and wakes") {
    pool_fixture_t fix(1);
    auto actor = fix.make_actor("a");
    const components::session::session_id_t session;

    auto first = wait_ready(fix.pool.acquire(bk::lease_request_t{
        .owner = actor.get(),
        .transaction = std::uint64_t{7},
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    }));
    REQUIRE_FALSE(first.has_error());
    auto waiting = fix.pool.acquire(bk::lease_request_t{
        .owner = actor.get(),
        .transaction = std::uint64_t{7},
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    });
    REQUIRE_FALSE(waiting.is_ready());
    REQUIRE(fix.pool.waiting() == 1);

    fix.pool.release(first.value(), true);
    REQUIRE(waiting.is_ready());
    auto answer = std::move(waiting).take_ready();
    REQUIRE(answer.has_error());
    CHECK(answer.error().type == core::error_code_t::connection_closed);
    CHECK(fix.pool.waiting() == 0);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (actor->loop_passes() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    CHECK(actor->loop_passes() >= 1);
}

TEST_CASE("session: check_after_idle skips ping on hot connections and pings after idle") {
    pg_session_stack_t stack;
    stack.server.add_table({"shop", "public", "t", {column("id", logical_type::BIGINT)}, {{std::int64_t{1}}}});
    stack.session->set_check_after_idle(std::chrono::milliseconds(80));
    REQUIRE_FALSE(stack.session->connect().contains_error());
    CHECK(stack.raw->pings.load() == 0);

    REQUIRE_FALSE(stack.read(R"(SELECT "id" FROM "public"."t")").has_error());
    REQUIRE_FALSE(stack.read(R"(SELECT "id" FROM "public"."t")").has_error());
    CHECK(stack.raw->pings.load() == 0);

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    REQUIRE_FALSE(stack.read(R"(SELECT "id" FROM "public"."t")").has_error());
    CHECK(stack.raw->pings.load() == 1);
}

TEST_CASE("session: safe retry repeats a read once on a stale socket, never a write or timeout") {
    SECTION("read outside a transaction retries once after stale failure") {
        pg_session_stack_t stack;
        stack.server.add_table({"shop", "public", "t", {column("id", logical_type::BIGINT)}, {{std::int64_t{1}}}});
        stack.session->set_check_after_idle(std::chrono::milliseconds(60'000));
        REQUIRE_FALSE(stack.session->connect().contains_error());
        stack.server.set_down(true);
        CHECK_FALSE(stack.raw->isConnected());
        stack.server.set_down(false);

        auto rows = stack.read(R"(SELECT "id" FROM "public"."t")");
        REQUIRE_FALSE(rows.has_error());
        CHECK(stack.raw->reconnects.load() == 1);
    }
    SECTION("read does not retry when last_error_timed_out is true") {
        pg_session_stack_t stack;
        stack.session->set_check_after_idle(std::chrono::milliseconds(60'000));
        REQUIRE_FALSE(stack.session->connect().contains_error());
        stack.raw->timed_out.store(true);
        stack.server.fail_statements("SELECT slow", core::error_code_t::io_error, "statement timeout");

        auto rows = stack.read("SELECT slow");
        REQUIRE(rows.has_error());
        CHECK(stack.raw->reconnects.load() == 0);
    }
    SECTION("write never retries on a stale socket") {
        pg_session_stack_t stack;
        stack.session->set_check_after_idle(std::chrono::milliseconds(60'000));
        REQUIRE_FALSE(stack.session->connect().contains_error());
        stack.server.set_down(true);
        CHECK_FALSE(stack.raw->isConnected());
        stack.server.set_down(false);

        auto written = stack.write("INSERT INTO t VALUES (1)");
        REQUIRE(written.has_error());
        CHECK(stack.raw->reconnects.load() == 0);
    }
}

TEST_CASE("pool: dynamic min_size..max_size prefers open slots, shrinks idle slots, preserves pins") {
    std::pmr::synchronized_pool_resource resource;
    fake_backend_t server(backend_type_t::PostgreSQL);
    sched_holder_t sched{2};
    pg_pool_t pool(&resource,
                   bk::backend_key_t{backend_type_t::PostgreSQL, "h", "5432", "u", "d"},
                   sched.pool.get());
    pool.set_idle_timeout(std::chrono::milliseconds(50));

    std::vector<bk::session_ptr> sessions;
    std::vector<bk_pg::pg_session_t*> raw_sessions;
    for (int i = 1; i <= 3; ++i) {
        auto s = fake_pg_session(&resource, "a", server, i, &pool.casts());
        if (i == 1) {
            REQUIRE_FALSE(s->connect().contains_error());
        } else {
            s->mark_lazy();
        }
        raw_sessions.push_back(static_cast<bk_pg::pg_session_t*>(s.get()));
        sessions.push_back(std::move(s));
    }
    pool.add_sessions(std::move(sessions), 1);
    CHECK(pool.size() == 3);
    CHECK(pool.min_size() == 1);
    CHECK(pool.open_count() == 1);

    auto actor = actor_zeta::spawn<bk::backend_actor_t>(&resource,
                                                      bk::alias_t{"a", backend_type_t::PostgreSQL},
                                                      components::session::session_id_t{},
                                                      pool);
    const components::session::session_id_t session;

    auto s0 = wait_ready(pool.acquire(bk::lease_request_t{
        .owner = actor.get(),
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    }));
    REQUIRE_FALSE(s0.has_error());
    CHECK(s0.value() == bk::slot_id_t{0});

    auto s1 = wait_ready(pool.acquire(bk::lease_request_t{
        .owner = actor.get(),
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    }));
    REQUIRE_FALSE(s1.has_error());
    CHECK(s1.value() != bk::slot_id_t{0});
    REQUIRE_FALSE(raw_sessions[static_cast<std::size_t>(s1.value())]->connect().contains_error());
    CHECK(pool.open_count() == 2);

    auto s2 = wait_ready(pool.acquire(bk::lease_request_t{
        .owner = actor.get(),
        .transaction = std::uint64_t{99},
        .session = session,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    }));
    REQUIRE_FALSE(s2.has_error());
    REQUIRE_FALSE(raw_sessions[static_cast<std::size_t>(s2.value())]->connect().contains_error());
    CHECK(pool.open_count() == 3);

    pool.release(s0.value(), false);
    pool.release(s1.value(), false);
    pool.release(s2.value(), false);

    const auto closed = pool.reap_idle(std::chrono::steady_clock::now() + std::chrono::milliseconds(100));
    CHECK(closed == 2);
    CHECK(pool.open_count() == 1);
    CHECK(raw_sessions[static_cast<std::size_t>(s2.value())]->is_open());

    auto s2_end = wait_ready(pool.acquire(bk::lease_request_t{
        .owner = actor.get(),
        .transaction = std::uint64_t{99},
        .session = session,
        .ending = true,
        .timeout = std::chrono::milliseconds(100),
        .alias = "a",
    }));
    REQUIRE_FALSE(s2_end.has_error());
    pool.release(s2_end.value(), true);
    const auto closed2 = pool.reap_idle(std::chrono::steady_clock::now() + std::chrono::milliseconds(100));
    CHECK(closed2 == 0);
    CHECK(pool.open_count() == 1);

    actor.reset();
    pool.cancel_all();
    sched.stop();
}
