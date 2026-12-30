// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/backend_actor.hpp"
#include "backends/common/backend_pool.hpp"
#include "backends/common/stream_window.hpp"

#include <actor-zeta/scheduler/sharing_scheduler.hpp>
#include <actor-zeta/spawn.hpp>
#include <catch2/catch_all.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace bk = otterstax::backends;

namespace {
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;
    using namespace std::chrono_literals;

    template<typename Future>
    auto wait_ready(Future future, std::chrono::milliseconds limit = 5s) {
        const auto deadline = std::chrono::steady_clock::now() + limit;
        while (!future.is_ready()) {
            REQUIRE(std::chrono::steady_clock::now() < deadline);
            std::this_thread::sleep_for(1ms);
        }
        REQUIRE_FALSE(future.failed());
        return std::move(future).take_ready();
    }

    template<typename Pred>
    bool wait_until(Pred&& pred, std::chrono::milliseconds limit = 5s) {
        const auto deadline = std::chrono::steady_clock::now() + limit;
        while (!pred()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
    }

    class tracking_resource_t final : public std::pmr::memory_resource {
    public:
        explicit tracking_resource_t(std::pmr::memory_resource* upstream)
            : upstream_(upstream) {}

        std::size_t live_bytes() const noexcept { return live_.load(std::memory_order_relaxed); }
        std::size_t peak_bytes() const noexcept { return peak_.load(std::memory_order_relaxed); }

    private:
        void* do_allocate(std::size_t bytes, std::size_t alignment) override {
            void* p = upstream_->allocate(bytes, alignment);
            const auto cur = live_.fetch_add(bytes, std::memory_order_relaxed) + bytes;
            auto prev = peak_.load(std::memory_order_relaxed);
            while (cur > prev && !peak_.compare_exchange_weak(prev, cur, std::memory_order_relaxed)) {
            }
            return p;
        }
        void do_deallocate(void* p, std::size_t bytes, std::size_t alignment) override {
            live_.fetch_sub(bytes, std::memory_order_relaxed);
            upstream_->deallocate(p, bytes, alignment);
        }
        bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }

        std::pmr::memory_resource* upstream_;
        std::atomic<std::size_t> live_{0};
        std::atomic<std::size_t> peak_{0};
    };

    data_chunk_t make_id_page(std::pmr::memory_resource* resource, std::int64_t start, std::uint64_t rows) {
        std::pmr::vector<complex_logical_type> types{resource};
        types.push_back(complex_logical_type{logical_type::BIGINT});
        data_chunk_t chunk(resource, types, rows);
        for (std::uint64_t i = 0; i < rows; ++i) {
            chunk.set_value(0, i, start + static_cast<std::int64_t>(i));
        }
        chunk.set_cardinality(rows);
        return chunk;
    }

    struct stream_driver_t {
        using producer_fn = std::function<void(bk::stream_window_t*)>;

        explicit stream_driver_t(std::pmr::memory_resource* resource)
            : resource_(resource) {}
        ~stream_driver_t() { join_all(); }

        void set_producer(producer_fn fn) {
            std::lock_guard lock(mutex_);
            producer_ = std::move(fn);
        }

        actor_zeta::unique_future<void> launch(bk::stream_window_t* window, bk::backend_actor_t* owner) {
            producer_fn fn;
            {
                std::lock_guard lock(mutex_);
                fn = producer_;
            }
            actor_zeta::promise<void> promise(resource_);
            auto future = promise.get_future();
            std::lock_guard lock(mutex_);
            threads_.emplace_back([fn = std::move(fn), window, owner, promise = std::move(promise)]() mutable {
                {
                    bk::stream_producer_guard_t guard(window);
                    if (fn) {
                        fn(window);
                    }
                }
                promise.set_value();
                if (owner != nullptr) {
                    owner->wake();
                }
            });
            return future;
        }

        void join_all() {
            std::vector<std::thread> to_join;
            {
                std::lock_guard lock(mutex_);
                to_join.swap(threads_);
            }
            for (auto& t : to_join) {
                if (t.joinable()) {
                    t.join();
                }
            }
        }

    private:
        std::pmr::memory_resource* resource_;
        std::mutex mutex_;
        producer_fn producer_;
        std::vector<std::thread> threads_;
    };

    class fake_stream_session_t final : public bk::backend_session_t {
    public:
        fake_stream_session_t(std::pmr::memory_resource* resource, stream_driver_t* driver)
            : resource_(resource)
            , driver_(driver) {}

        core::error_t connect() override { return core::error_t::no_error(); }
        void cancel() noexcept override { cancelled.store(true, std::memory_order_release); }
        void close_idle() noexcept override {}
        void mark_lazy() noexcept override {}
        bool is_open() const noexcept override { return true; }
        bool is_connecting() const noexcept override { return false; }
        bool session_refused() const noexcept override { return false; }
        void set_reachability(otterstax::federation::reachability_t*) noexcept override {}
        void set_check_after_idle(std::chrono::milliseconds) noexcept override {}

        core::result_wrapper_t<otterstax::federation::discovered_tables_t>
        discover_now(const qualified_name_t&) override {
            return otterstax::federation::discovered_tables_t{resource_};
        }

        actor_zeta::unique_future<bk::rows_answer_t>
        send_read(scheduler_t*,
                  std::string,
                  std::vector<std::optional<std::string>>,
                  std::vector<complex_logical_type>,
                  core::date::time_zone_t,
                  bool,
                  std::uint64_t,
                  bk::backend_actor_t*) override {
            actor_zeta::promise<bk::rows_answer_t> p(resource_);
            auto f = p.get_future();
            p.set_value(std::vector<data_chunk_t>{});
            return f;
        }

        actor_zeta::unique_future<void>
        send_stream_read(scheduler_t*,
                         std::string,
                         std::vector<std::optional<std::string>>,
                         std::vector<complex_logical_type>,
                         core::date::time_zone_t,
                         bool,
                         std::uint64_t,
                         bk::stream_window_t* window,
                         bk::backend_actor_t* owner) override {
            return driver_->launch(window, owner);
        }

        actor_zeta::unique_future<core::result_wrapper_t<bk::write_answer_t>>
        send_write(scheduler_t*,
                   std::string,
                   bk::write_kind_t,
                   bool,
                   qualified_name_t,
                   bk::backend_actor_t*) override {
            actor_zeta::promise<core::result_wrapper_t<bk::write_answer_t>> p(resource_);
            auto f = p.get_future();
            p.set_value(bk::write_answer_t{});
            return f;
        }

        actor_zeta::unique_future<core::error_t>
        send_step(scheduler_t*, bk::transaction_step_t, std::string, bk::backend_actor_t*) override {
            actor_zeta::promise<core::error_t> p(resource_);
            auto f = p.get_future();
            p.set_value(core::error_t::no_error());
            return f;
        }

        actor_zeta::unique_future<core::result_wrapper_t<otterstax::federation::discovered_tables_t>>
        send_discover(scheduler_t*, qualified_name_t, bk::backend_actor_t*) override {
            actor_zeta::promise<core::result_wrapper_t<otterstax::federation::discovered_tables_t>> p(resource_);
            auto f = p.get_future();
            p.set_value(otterstax::federation::discovered_tables_t{resource_});
            return f;
        }

        std::atomic<bool> cancelled{false};

    private:
        std::pmr::memory_resource* resource_;
        stream_driver_t* driver_;
    };

    struct stream_fixture_t {
        static constexpr auto k_table_oid = bk::oid_t{10};

        explicit stream_fixture_t(std::size_t window_size, std::size_t session_count = 1)
            : page_resource(std::pmr::new_delete_resource())
            , sched(1, 1000)
            , pool(&resource,
                   bk::backend_key_t{backend_type_t::PostgreSQL, "h", "5432", "u", "d"},
                   &sched)
            , driver(&resource) {
            sched.start();
            pool.set_fetch_policy(bk::fetch_mode_t::stream, window_size);
            std::vector<bk::session_ptr> sessions;
            for (std::size_t i = 0; i < session_count; ++i) {
                sessions.push_back(bk::make_session<fake_stream_session_t>(&resource, &driver));
            }
            pool.add_sessions(std::move(sessions));
            bk::dialect_capabilities_t caps{.transactions = true,
                                            .returning = false,
                                            .explain_mutations = false,
                                            .ddl_in_transaction = false,
                                            .max_rows_per_write = 1000};
            actor = actor_zeta::spawn<bk::backend_actor_t>(&resource,
                                                           bk::alias_t{"st", backend_type_t::PostgreSQL},
                                                           components::session::session_id_t{},
                                                           pool,
                                                           caps);
            complex_logical_type id{logical_type::BIGINT};
            id.set_alias("id");
            actor->load_tables({bk::registered_table_t{k_table_oid,
                                                       qualified_name_t{core::connection_name_t{"st"},
                                                                        core::dbname_t{"shop"},
                                                                        core::schema_t{"public"},
                                                                        core::relname_t{"t"}},
                                                       "public",
                                                       "t",
                                                       {bk::registered_column_t{bk::oid_t{1}, "id", id, "id"}}}});
        }

        ~stream_fixture_t() {
            pool.cancel_all();
            driver.join_all();
            sched.stop();
            actor.reset();
        }

        auto fetch(std::uint64_t cursor_id,
                   std::uint64_t txn = 0,
                   std::uint64_t cmd = 0,
                   components::session::session_id_t session = {}) {
            components::table::transaction_data data{txn, 0};
            data.command_id = cmd;
            auto [needs_sched, future] = actor_zeta::send(actor.get(),
                                                          &bk::backend_actor_t::storage_fetch_next_batch,
                                                          components::execution_context_t{.session = session, .txn = data},
                                                          k_table_oid,
                                                          cursor_id,
                                                          std::int64_t{-1},
                                                          std::vector<std::size_t>{});
            std::ignore = needs_sched;
            return std::move(future);
        }

        void close(std::uint64_t cursor_id, components::session::session_id_t session = {}) {
            auto [needs_sched, future] = actor_zeta::send(actor.get(),
                                                          &bk::backend_actor_t::storage_close_cursor,
                                                          components::execution_context_t{.session = session},
                                                          k_table_oid,
                                                          cursor_id);
            std::ignore = needs_sched;
            wait_ready(std::move(future));
        }

        std::pmr::synchronized_pool_resource resource;
        tracking_resource_t page_resource;
        actor_zeta::scheduler::sharing_scheduler sched;
        bk::backend_pool_t pool;
        stream_driver_t driver;
        std::unique_ptr<bk::backend_actor_t, actor_zeta::pmr::deleter_t> actor{
            nullptr,
            actor_zeta::pmr::deleter_t{std::pmr::new_delete_resource()}};
    };
} // namespace

TEST_CASE("stream_window: push blocks at capacity K and returns timed_out when consumer stalls") {
    tracking_resource_t tracker(std::pmr::new_delete_resource());
    bk::stream_window_t window(2, nullptr);
    const auto now = std::chrono::steady_clock::now();

    REQUIRE(window.push(make_id_page(&tracker, 0, 128), now + 1s) == bk::push_status_t::ok);
    REQUIRE(window.push(make_id_page(&tracker, 128, 128), now + 1s) == bk::push_status_t::ok);
    const auto two_pages_bytes = tracker.live_bytes();
    CHECK(two_pages_bytes > 0);

    const auto timed_out = window.push(make_id_page(&tracker, 256, 128), std::chrono::steady_clock::now() + 40ms);
    CHECK(timed_out == bk::push_status_t::timed_out);
    CHECK(tracker.live_bytes() == two_pages_bytes);

    std::pmr::vector<complex_logical_type> empty_types{&tracker};
    data_chunk_t out(&tracker, empty_types, 0);
    core::error_t err = core::error_t::no_error();
    REQUIRE(window.try_pop(out, err) == bk::pop_status_t::page);
    CHECK(out.get_value<std::int64_t>(0, 0) == 0);
    REQUIRE(window.try_pop(out, err) == bk::pop_status_t::page);
    CHECK(out.get_value<std::int64_t>(0, 0) == 128);
    CHECK(window.try_pop(out, err) == bk::pop_status_t::empty_wait);
}

TEST_CASE("stream: window bounds peak materialized pages and preserves FIFO order") {
    constexpr std::size_t k_window = 2;
    constexpr int k_pages = 10;
    constexpr std::uint64_t k_rows = 256;

    stream_fixture_t fix(k_window);
    std::atomic<int> pushed{0};
    std::atomic<int> completed{0};
    std::atomic<bool> failed_push{false};
    fix.driver.set_producer([&](bk::stream_window_t* window) {
        for (int i = 0; i < k_pages; ++i) {
            auto status =
                window->push(make_id_page(&fix.page_resource, i * 1000, k_rows), std::chrono::steady_clock::now() + 5s);
            if (status != bk::push_status_t::ok) {
                failed_push.store(true);
                return;
            }
            pushed.fetch_add(1);
        }
        completed.fetch_add(1);
        window->finish_eof();
    });

    auto first = wait_ready(fix.fetch(0));
    REQUIRE_FALSE(first.has_error());
    REQUIRE(first.value().batch);
    const auto cursor_id = first.value().cursor_id;
    CHECK(first.value().batch->size() == k_rows);
    CHECK(first.value().batch->get_value<std::int64_t>(0, 0) == 0);

    // Wait until the producer fills the K=2 window and blocks before finishing remaining pages.
    REQUIRE(wait_until([&] { return pushed.load() >= static_cast<int>(k_window + 1); }));
    std::this_thread::sleep_for(30ms);
    CHECK(pushed.load() == static_cast<int>(k_window + 1));
    CHECK(completed.load() == 0);

    const auto held_peak = fix.page_resource.peak_bytes();
    tracking_resource_t measure(std::pmr::new_delete_resource());
    std::size_t one_page_bytes = 0;
    {
        auto sample = make_id_page(&measure, 0, k_rows);
        one_page_bytes = measure.peak_bytes();
        std::ignore = sample;
    }
    // Consumer holds 1 page, window holds k_window pages, blocked producer holds 1 pending page.
    CHECK(held_peak <= one_page_bytes * (k_window + 2));
    CHECK(held_peak < one_page_bytes * k_pages);

    std::vector<std::int64_t> seen{first.value().batch->get_value<std::int64_t>(0, 0)};
    first.value().batch.reset();
    for (;;) {
        auto next = wait_ready(fix.fetch(cursor_id));
        REQUIRE_FALSE(next.has_error());
        REQUIRE(next.value().batch);
        if (next.value().batch->size() == 0) {
            break;
        }
        seen.push_back(next.value().batch->get_value<std::int64_t>(0, 0));
    }

    fix.driver.join_all();
    CHECK_FALSE(failed_push.load());
    CHECK(completed.load() == 1);
    REQUIRE(seen.size() == k_pages);
    for (int i = 0; i < k_pages; ++i) {
        CHECK(seen[static_cast<std::size_t>(i)] == i * 1000);
    }
}

TEST_CASE("stream: first page arrives before producer finishes remaining pages (TTFB)") {
    stream_fixture_t fix(4);
    std::atomic<bool> release_tail{false};
    std::atomic<bool> producer_finished{false};
    std::atomic<bool> producer_ok{true};
    fix.driver.set_producer([&](bk::stream_window_t* window) {
        if (window->push(make_id_page(&fix.page_resource, 42, 1), std::chrono::steady_clock::now() + 5s) !=
            bk::push_status_t::ok) {
            producer_ok.store(false);
            return;
        }
        if (!wait_until([&] { return release_tail.load(); })) {
            producer_ok.store(false);
            return;
        }
        if (window->push(make_id_page(&fix.page_resource, 99, 1), std::chrono::steady_clock::now() + 5s) !=
            bk::push_status_t::ok) {
            producer_ok.store(false);
            return;
        }
        window->finish_eof();
        producer_finished.store(true);
    });

    auto first = wait_ready(fix.fetch(0));
    REQUIRE_FALSE(first.has_error());
    REQUIRE(first.value().batch);
    CHECK(first.value().batch->get_value<std::int64_t>(0, 0) == 42);
    CHECK_FALSE(producer_finished.load());

    const auto cursor_id = first.value().cursor_id;
    release_tail.store(true);

    auto second = wait_ready(fix.fetch(cursor_id));
    REQUIRE_FALSE(second.has_error());
    REQUIRE(second.value().batch);
    CHECK(second.value().batch->get_value<std::int64_t>(0, 0) == 99);

    auto eof = wait_ready(fix.fetch(cursor_id));
    REQUIRE_FALSE(eof.has_error());
    REQUIRE(eof.value().batch);
    CHECK(eof.value().batch->size() == 0);
    fix.driver.join_all();
    CHECK(producer_ok.load());
    CHECK(producer_finished.load());
}

TEST_CASE("stream: pool slot is released once producer hits EOF before consumer drains window") {
    stream_fixture_t fix(4, 1);
    std::atomic<bool> producer_done{false};
    std::atomic<bool> producer_ok{true};
    fix.driver.set_producer([&](bk::stream_window_t* window) {
        for (int i = 0; i < 3; ++i) {
            if (window->push(make_id_page(&fix.page_resource, i, 1), std::chrono::steady_clock::now() + 5s) !=
                bk::push_status_t::ok) {
                producer_ok.store(false);
                return;
            }
        }
        window->finish_eof();
        producer_done.store(true);
    });

    auto first = wait_ready(fix.fetch(0));
    REQUIRE_FALSE(first.has_error());
    const auto cursor_id = first.value().cursor_id;
    REQUIRE(wait_until([&] { return producer_done.load(); }));

    // The single pool slot must become acquirable while pages 1 and 2 are still unread in the window.
    auto probe = fix.pool.acquire(bk::lease_request_t{
        .owner = fix.actor.get(),
        .session = components::session::session_id_t{},
        .timeout = 2s,
        .alias = "st",
    });
    auto slot = wait_ready(std::move(probe));
    REQUIRE_FALSE(slot.has_error());
    fix.pool.release(slot.value(), false);

    auto second = wait_ready(fix.fetch(cursor_id));
    REQUIRE_FALSE(second.has_error());
    REQUIRE(second.value().batch);
    CHECK(second.value().batch->get_value<std::int64_t>(0, 0) == 1);
    auto third = wait_ready(fix.fetch(cursor_id));
    REQUIRE_FALSE(third.has_error());
    REQUIRE(third.value().batch);
    CHECK(third.value().batch->get_value<std::int64_t>(0, 0) == 2);
    auto eof = wait_ready(fix.fetch(cursor_id));
    REQUIRE_FALSE(eof.has_error());
    REQUIRE(eof.value().batch);
    CHECK(eof.value().batch->size() == 0);
    CHECK(producer_ok.load());
}

TEST_CASE("stream: early close_cursor unblocks blocked producer and cleans up without leaks") {
    stream_fixture_t fix(1, 1);
    std::atomic<int> pushed{0};
    std::atomic<bool> saw_cancelled{false};
    std::atomic<bool> producer_ok{true};
    fix.driver.set_producer([&](bk::stream_window_t* window) {
        for (int i = 0; i < 10; ++i) {
            const auto status =
                window->push(make_id_page(&fix.page_resource, i, 64), std::chrono::steady_clock::now() + 5s);
            if (status == bk::push_status_t::cancelled) {
                saw_cancelled.store(true);
                return;
            }
            if (status != bk::push_status_t::ok) {
                producer_ok.store(false);
                return;
            }
            pushed.fetch_add(1);
        }
        window->finish_eof();
    });

    auto first = wait_ready(fix.fetch(0));
    REQUIRE_FALSE(first.has_error());
    const auto cursor_id = first.value().cursor_id;
    first.value().batch.reset();

    REQUIRE(wait_until([&] { return pushed.load() == 2; }));
    fix.close(cursor_id);
    fix.driver.join_all();
    CHECK(producer_ok.load());
    CHECK(saw_cancelled.load());

    REQUIRE(wait_until([&] { return fix.page_resource.live_bytes() == 0; }));
    CHECK(fix.page_resource.live_bytes() == 0);

    auto probe = wait_ready(fix.pool.acquire(bk::lease_request_t{
        .owner = fix.actor.get(),
        .session = components::session::session_id_t{},
        .timeout = 2s,
        .alias = "st",
    }));
    REQUIRE_FALSE(probe.has_error());
    fix.pool.release(probe.value(), false);
}

TEST_CASE("stream: mid-stream error propagates after buffered pages and reports statement failure") {
    stream_fixture_t fix(4, 1);
    std::atomic<bool> producer_ok{true};
    fix.driver.set_producer([&](bk::stream_window_t* window) {
        if (window->push(make_id_page(&fix.page_resource, 7, 1), std::chrono::steady_clock::now() + 5s) !=
            bk::push_status_t::ok) {
            producer_ok.store(false);
            return;
        }
        window->finish_error(core::error_t{core::error_code_t::io_error, std::pmr::string{"boom", &fix.resource}});
    });

    auto first = wait_ready(fix.fetch(0, 11, 22));
    REQUIRE_FALSE(first.has_error());
    REQUIRE(first.value().batch);
    REQUIRE(first.value().batch->get_value<std::int64_t>(0, 0) == 7);
    const auto cursor_id = first.value().cursor_id;

    auto second = wait_ready(fix.fetch(cursor_id, 11, 22));
    REQUIRE(second.has_error());
    CHECK(second.error().type == core::error_code_t::io_error);
    CHECK(std::string{second.error().what.c_str()}.find("boom") != std::string::npos);
    fix.driver.join_all();
    CHECK(producer_ok.load());

    // Subsequent fetch under the same statement must fail immediately with the recorded error.
    auto replay = wait_ready(fix.fetch(0, 11, 22));
    REQUIRE(replay.has_error());
    CHECK(replay.error().type == core::error_code_t::io_error);
}

TEST_CASE("stream: fail_statement and end_session cancel active streaming cursors") {
    SECTION("fail_statement") {
        stream_fixture_t fix(1, 1);
        std::atomic<bool> saw_cancelled{false};
        std::atomic<bool> first_pushed{false};
        std::atomic<bool> producer_ok{true};
        fix.driver.set_producer([&](bk::stream_window_t* window) {
            if (window->push(make_id_page(&fix.page_resource, 1, 1), std::chrono::steady_clock::now() + 5s) !=
                bk::push_status_t::ok) {
                producer_ok.store(false);
                return;
            }
            first_pushed.store(true);
            while (!window->is_cancelled()) {
                std::this_thread::sleep_for(1ms);
            }
            saw_cancelled.store(true);
        });

        auto first = wait_ready(fix.fetch(0, 5, 6));
        REQUIRE_FALSE(first.has_error());
        REQUIRE(first_pushed.load());
        const auto cursor_id = first.value().cursor_id;

        auto pending = fix.fetch(cursor_id, 5, 6);
        wait_ready(fix.actor->send_fail_statement(
            5,
            6,
            core::error_t{core::error_code_t::io_error, std::pmr::string{"peer failed", &fix.resource}}));

        auto failed = wait_ready(std::move(pending));
        REQUIRE(failed.has_error());
        CHECK(failed.error().type == core::error_code_t::io_error);
        fix.driver.join_all();
        CHECK(producer_ok.load());
        CHECK(saw_cancelled.load());
    }

    SECTION("end_session") {
        stream_fixture_t fix(1, 1);
        const components::session::session_id_t session;
        std::atomic<bool> saw_cancelled{false};
        std::atomic<bool> producer_ok{true};
        fix.driver.set_producer([&](bk::stream_window_t* window) {
            if (window->push(make_id_page(&fix.page_resource, 1, 1), std::chrono::steady_clock::now() + 5s) !=
                bk::push_status_t::ok) {
                producer_ok.store(false);
                return;
            }
            while (!window->is_cancelled()) {
                std::this_thread::sleep_for(1ms);
            }
            saw_cancelled.store(true);
        });

        auto first = wait_ready(fix.fetch(0, 0, 0, session));
        REQUIRE_FALSE(first.has_error());
        const auto cursor_id = first.value().cursor_id;

        auto pending = fix.fetch(cursor_id, 0, 0, session);
        wait_ready(fix.actor->send_end_session(session));

        auto failed = wait_ready(std::move(pending));
        REQUIRE(failed.has_error());
        CHECK(failed.error().type == core::error_code_t::connection_closed);
        fix.driver.join_all();
        CHECK(producer_ok.load());
        CHECK(saw_cancelled.load());
    }
}

TEST_CASE("stream: pool.cancel_all immediately unblocks producer stuck in full window with max deadline") {
    stream_fixture_t fix(1, 1);
    std::atomic<int> pushed{0};
    std::atomic<bool> about_to_block{false};
    std::atomic<bool> producer_done{false};
    std::atomic<bool> saw_cancelled{false};
    std::atomic<bool> producer_ok{true};
    fix.driver.set_producer([&](bk::stream_window_t* window) {
        constexpr auto max_deadline = std::chrono::steady_clock::time_point::max();
        for (int i = 0; i < 3; ++i) {
            if (i == 2) {
                about_to_block.store(true);
            }
            const auto status = window->push(make_id_page(&fix.page_resource, i, 64), max_deadline);
            if (status == bk::push_status_t::cancelled) {
                saw_cancelled.store(true);
                producer_done.store(true);
                return;
            }
            if (status != bk::push_status_t::ok) {
                producer_ok.store(false);
                producer_done.store(true);
                return;
            }
            pushed.fetch_add(1);
        }
        window->finish_eof();
        producer_done.store(true);
    });

    auto first = wait_ready(fix.fetch(0));
    REQUIRE_FALSE(first.has_error());
    REQUIRE(first.value().batch);
    const auto cursor_id = first.value().cursor_id;
    first.value().batch.reset();

    REQUIRE(wait_until([&] { return pushed.load() == 2 && about_to_block.load(); }));
    std::this_thread::sleep_for(30ms);
    CHECK_FALSE(producer_done.load());

    const auto start = std::chrono::steady_clock::now();
    fix.pool.cancel_all();
    fix.driver.join_all();
    const auto elapsed = std::chrono::steady_clock::now() - start;

    CHECK(elapsed < 2s);
    CHECK(producer_ok.load());
    CHECK(saw_cancelled.load());

    auto next = wait_ready(fix.fetch(cursor_id));
    REQUIRE_FALSE(next.has_error());
    REQUIRE(next.value().batch);
    CHECK(next.value().batch->size() == 0);

    REQUIRE(wait_until([&] { return fix.page_resource.live_bytes() == 0; }));
    CHECK(fix.page_resource.live_bytes() == 0);

    auto probe = wait_ready(fix.pool.acquire(bk::lease_request_t{
        .owner = fix.actor.get(),
        .session = components::session::session_id_t{},
        .timeout = 2s,
        .alias = "st",
    }));
    REQUIRE_FALSE(probe.has_error());
    fix.pool.release(probe.value(), false);
}
