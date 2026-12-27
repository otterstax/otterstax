// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_session.hpp"
#include "backends/common/stream_window.hpp"
#include "utility/wait_barrier.hpp"

#include <actor-zeta/actor/basic_actor.hpp>
#include <actor-zeta/actor/dispatch.hpp>
#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/detail/behavior_t.hpp>
#include <actor-zeta/detail/future.hpp>
#include <components/casts/cast_registry.hpp>
#include <components/log/log.hpp>

#include <boost/asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace otterstax::backends {
    // Shared transaction and savepoint state for transactional SQL sessions (PostgreSQL, MySQL).
    struct sql_transaction_t {
        bool in_transaction{false};
        std::vector<std::string> savepoints;
        std::optional<std::size_t> broken_savepoints{};
        core::error_code_t broken_code{core::error_code_t::internal_error};
        std::string broken_what;

        [[nodiscard]] bool is_broken() const noexcept { return broken_savepoints.has_value(); }
        void clear() noexcept {
            in_transaction = false;
            savepoints.clear();
            broken_savepoints.reset();
            broken_what.clear();
        }
    };

    [[nodiscard]] std::optional<std::string> format_transaction_statement(transaction_step_t step,
                                                                          std::string_view savepoint,
                                                                          std::string_view begin_sql,
                                                                          char quote);

    // Non-template Template Method base for SQL sessions sharing lifecycle, readiness, and retry logic.
    class scheduled_session_base_t : public backend_session_t {
    public:
        scheduled_session_base_t(std::pmr::memory_resource* resource,
                                 std::string log_label,
                                 const components::casts::cast_registry_t* casts);
        scheduled_session_base_t(const scheduled_session_base_t&) = delete;
        scheduled_session_base_t& operator=(const scheduled_session_base_t&) = delete;
        ~scheduled_session_base_t() override;

        core::error_t connect() override;
        void cancel() noexcept override;
        void close_idle() noexcept override;
        void mark_lazy() noexcept override;
        bool is_open() const noexcept override { return open_.load(std::memory_order_acquire); }
        bool is_connecting() const noexcept override { return connecting_.load(std::memory_order_acquire); }
        bool session_refused() const noexcept override { return session_refused_; }
        void set_reachability(federation::reachability_t* reachability) noexcept override {
            reachability_ = reachability;
        }
        void set_check_after_idle(std::chrono::milliseconds interval) noexcept override {
            check_after_idle_ = interval;
        }

        core::result_wrapper_t<federation::discovered_tables_t>
        discover_now(const qualified_name_t& scope) override;

    protected:
        struct stream_run_result_t {
            core::error_t error{core::error_t::no_error()};
            bool aborted{false};
            bool pushed_any{false};
            bool finished_error{false};
            bool connection_dropped{false};
        };

        [[nodiscard]] core::error_t error(core::error_code_t code, std::string_view what) const;
        [[nodiscard]] core::error_t ready();
        [[nodiscard]] core::error_t reconnect();
        [[nodiscard]] bool can_retry_stale(const core::error_t& failed) const noexcept;
        [[nodiscard]] std::chrono::steady_clock::time_point stream_deadline() const noexcept;
        void reset_session();
        void mark_used() noexcept;
        void mark_reopen() noexcept;
        void set_waker(backend_actor_t* waker) noexcept { waker_ = waker; }
        [[nodiscard]] backend_actor_t* take_waker() noexcept { return std::exchange(waker_, nullptr); }
        [[nodiscard]] bool is_cancelled() const noexcept { return cancelled_.load(std::memory_order_acquire); }
        static void wake_actor(backend_actor_t* waker) noexcept;

        [[nodiscard]] rows_answer_t
        execute_read(const std::string& sql,
                     const std::vector<std::optional<std::string>>& declared,
                     const std::vector<components::types::complex_logical_type>& target_types,
                     core::date::time_zone_t timezone,
                     bool as_answered,
                     std::uint64_t metadata);
        void execute_stream_read(const std::string& sql,
                                 const std::vector<std::optional<std::string>>& declared,
                                 const std::vector<components::types::complex_logical_type>& target_types,
                                 core::date::time_zone_t timezone,
                                 bool as_answered,
                                 std::uint64_t metadata,
                                 stream_window_t* window);
        [[nodiscard]] core::result_wrapper_t<write_answer_t>
        execute_write(const std::string& sql,
                      write_kind_t kind,
                      bool strict_store,
                      const qualified_name_t& table);
        [[nodiscard]] core::error_t run_sql_transaction_step(sql_transaction_t& txn,
                                                             transaction_step_t step,
                                                             std::string savepoint,
                                                             std::string_view begin_sql,
                                                             char quote,
                                                             bool rollback_to_savepoint_when_broken);

        template<typename R, typename Arg, typename Connector, typename Handler>
        auto run_connector_query(Connector& connector, std::string_view sql, Handler handler) {
            using outcome_t = otterstax::query_result_t<R>;
            try {
                auto outcome = otterstax::spawn_marshaled<R>(
                    io_,
                    otterstax::run_with_owned_handler<R, Arg>(connector, sql, std::move(handler)),
                    resource_);
                io_.restart();
                io_.run();
                return outcome.get();
            } catch (const std::exception& e) {
                return outcome_t{error(core::error_code_t::io_error, std::string{"the statement failed: "} + e.what())};
            }
        }

        // Connector / transport primitives implemented by each concrete dialect session.
        virtual bool do_has_connector() const noexcept = 0;
        virtual core::error_t do_connect() = 0;
        virtual bool do_is_closed() const noexcept = 0;
        virtual bool do_is_connected() const noexcept = 0;
        virtual bool do_is_transport_connected() const noexcept = 0;
        virtual core::error_t do_try_reconnect() = 0;
        virtual void do_close() = 0;
        virtual void do_cancel() noexcept = 0;
        virtual bool do_last_error_timed_out() const noexcept = 0;
        virtual std::chrono::milliseconds do_statement_timeout() const noexcept = 0;

        // Protocol hooks implemented by each concrete dialect session.
        virtual const char* do_dialect_name() const noexcept = 0;
        virtual core::error_t do_check_session() { return core::error_t::no_error(); }
        virtual bool do_in_transaction() const noexcept { return false; }
        virtual bool do_is_broken() const noexcept { return false; }
        virtual core::error_t do_broken_error(std::string_view) const { return core::error_t::no_error(); }
        virtual void do_note_failure(const core::error_t&) {}
        virtual core::error_t do_check_write(bool) const { return core::error_t::no_error(); }
        virtual bool do_supports_transactions() const noexcept { return false; }
        virtual bool do_update_last_used_on_stream_cancel() const noexcept { return false; }
        virtual core::error_t do_execute(std::string_view);
        virtual core::error_t do_commit() { return do_execute("COMMIT"); }
        virtual rows_answer_t do_read(const std::string& sql,
                                      const std::vector<std::optional<std::string>>& declared,
                                      const std::vector<components::types::complex_logical_type>& target_types,
                                      core::date::time_zone_t timezone,
                                      bool as_answered,
                                      std::uint64_t metadata) = 0;
        virtual stream_run_result_t
        do_stream_once(const std::string& sql,
                       const std::vector<std::optional<std::string>>& declared,
                       const std::vector<components::types::complex_logical_type>& target_types,
                       core::date::time_zone_t timezone,
                       bool as_answered,
                       std::uint64_t metadata,
                       stream_window_t* window,
                       std::chrono::steady_clock::time_point deadline) = 0;
        virtual core::result_wrapper_t<write_answer_t>
        do_write(const std::string& sql, write_kind_t kind, const qualified_name_t& table) = 0;
        virtual core::error_t do_step(transaction_step_t step, std::string savepoint);
        virtual core::result_wrapper_t<federation::discovered_tables_t>
        do_discover(const qualified_name_t& scope) = 0;

        std::pmr::memory_resource* resource_;
        std::string log_label_;
        log_t log_;
        boost::asio::io_context io_;
        const components::casts::cast_registry_t* casts_;
        federation::reachability_t* reachability_{nullptr};
        std::chrono::milliseconds check_after_idle_{30'000};
        std::optional<std::chrono::steady_clock::time_point> last_used_at_;
        backend_actor_t* waker_{nullptr};
        std::atomic<bool> cancelled_{false};
        std::atomic<bool> open_{false};
        std::atomic<bool> connecting_{false};
        bool reopen_{false};
        bool session_refused_{false};
    };

    // CRTP actor-zeta mixin implementing send_*() and behavior() once for scheduled dialect sessions.
    template<typename Derived>
    class scheduled_actor_session_t : public actor_zeta::actor::basic_actor<Derived>, public scheduled_session_base_t {
    public:
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;
        using rows_t = rows_answer_t;

        scheduled_actor_session_t(std::pmr::memory_resource* resource,
                                  std::string log_label,
                                  const components::casts::cast_registry_t* casts)
            : actor_zeta::actor::basic_actor<Derived>(resource)
            , scheduled_session_base_t(resource, std::move(log_label), casts) {}

        unique_future<rows_answer_t>
        send_read(scheduler_t* sched,
                  std::string sql,
                  std::vector<std::optional<std::string>> declared,
                  std::vector<components::types::complex_logical_type> target_types,
                  core::date::time_zone_t timezone,
                  bool as_answered,
                  std::uint64_t metadata,
                  backend_actor_t* waker) override {
            return enqueue_self(sched,
                                &scheduled_actor_session_t::actor_read,
                                std::move(sql),
                                std::move(declared),
                                std::move(target_types),
                                timezone,
                                as_answered,
                                metadata,
                                waker);
        }

        unique_future<void>
        send_stream_read(scheduler_t* sched,
                         std::string sql,
                         std::vector<std::optional<std::string>> declared,
                         std::vector<components::types::complex_logical_type> target_types,
                         core::date::time_zone_t timezone,
                         bool as_answered,
                         std::uint64_t metadata,
                         stream_window_t* window,
                         backend_actor_t* waker) override {
            return enqueue_self(sched,
                                &scheduled_actor_session_t::actor_stream_read,
                                std::move(sql),
                                std::move(declared),
                                std::move(target_types),
                                timezone,
                                as_answered,
                                metadata,
                                window,
                                waker);
        }

        unique_future<core::result_wrapper_t<write_answer_t>>
        send_write(scheduler_t* sched,
                   std::string sql,
                   write_kind_t kind,
                   bool strict_store,
                   qualified_name_t table,
                   backend_actor_t* waker) override {
            return enqueue_self(sched,
                                &scheduled_actor_session_t::actor_write,
                                std::move(sql),
                                kind,
                                strict_store,
                                std::move(table),
                                waker);
        }

        unique_future<core::error_t>
        send_step(scheduler_t* sched, transaction_step_t step, std::string savepoint, backend_actor_t* waker) override {
            if (!do_supports_transactions()) {
                actor_zeta::promise<core::error_t> promise(resource_);
                auto future = promise.get_future();
                promise.set_value(do_step(step, std::move(savepoint)));
                return future;
            }
            return enqueue_self(sched, &scheduled_actor_session_t::actor_step, step, std::move(savepoint), waker);
        }

        unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
        send_discover(scheduler_t* sched, qualified_name_t scope, backend_actor_t* waker) override {
            return enqueue_self(sched, &scheduled_actor_session_t::actor_discover, std::move(scope), waker);
        }

        unique_future<rows_answer_t>
        actor_read(std::string sql,
                   std::vector<std::optional<std::string>> declared,
                   std::vector<components::types::complex_logical_type> target_types,
                   core::date::time_zone_t timezone,
                   bool as_answered,
                   std::uint64_t metadata,
                   backend_actor_t* waker) {
            set_waker(waker);
            co_return execute_read(sql, declared, target_types, timezone, as_answered, metadata);
        }

        unique_future<void>
        actor_stream_read(std::string sql,
                          std::vector<std::optional<std::string>> declared,
                          std::vector<components::types::complex_logical_type> target_types,
                          core::date::time_zone_t timezone,
                          bool as_answered,
                          std::uint64_t metadata,
                          stream_window_t* window,
                          backend_actor_t* waker) {
            set_waker(waker);
            // Runs in a non-coroutine helper so mark_producer_done() completes before co_return settles the future.
            execute_stream_read(sql, declared, target_types, timezone, as_answered, metadata, window);
            co_return;
        }

        unique_future<core::result_wrapper_t<write_answer_t>>
        actor_write(std::string sql,
                    write_kind_t kind,
                    bool strict_store,
                    qualified_name_t table,
                    backend_actor_t* waker) {
            set_waker(waker);
            co_return execute_write(sql, kind, strict_store, table);
        }

        unique_future<core::error_t>
        actor_step(transaction_step_t step, std::string savepoint, backend_actor_t* waker) {
            set_waker(waker);
            co_return do_step(step, std::move(savepoint));
        }

        unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
        actor_discover(qualified_name_t scope, backend_actor_t* waker) {
            set_waker(waker);
            co_return discover_now(scope);
        }

        using dispatch_traits = actor_zeta::dispatch_traits<&scheduled_actor_session_t::actor_read,
                                                            &scheduled_actor_session_t::actor_stream_read,
                                                            &scheduled_actor_session_t::actor_write,
                                                            &scheduled_actor_session_t::actor_step,
                                                            &scheduled_actor_session_t::actor_discover>;

        actor_zeta::behavior_t behavior(actor_zeta::mailbox::message* msg) {
            switch (msg->command()) {
                case actor_zeta::msg_id<scheduled_actor_session_t, &scheduled_actor_session_t::actor_read>:
                    co_await actor_zeta::dispatch(this, &scheduled_actor_session_t::actor_read, msg);
                    break;
                case actor_zeta::msg_id<scheduled_actor_session_t, &scheduled_actor_session_t::actor_stream_read>:
                    co_await actor_zeta::dispatch(this, &scheduled_actor_session_t::actor_stream_read, msg);
                    break;
                case actor_zeta::msg_id<scheduled_actor_session_t, &scheduled_actor_session_t::actor_write>:
                    co_await actor_zeta::dispatch(this, &scheduled_actor_session_t::actor_write, msg);
                    break;
                case actor_zeta::msg_id<scheduled_actor_session_t, &scheduled_actor_session_t::actor_step>:
                    co_await actor_zeta::dispatch(this, &scheduled_actor_session_t::actor_step, msg);
                    break;
                case actor_zeta::msg_id<scheduled_actor_session_t, &scheduled_actor_session_t::actor_discover>:
                    co_await actor_zeta::dispatch(this, &scheduled_actor_session_t::actor_discover, msg);
                    break;
                default:
                    co_await static_cast<Derived*>(this)->dispatch_extra(msg);
                    break;
            }
            wake_actor(take_waker());
        }

        using scheduled_session_base_t::resource_;

    private:
        template<typename Method, typename... Args>
        auto enqueue_self(scheduler_t* sched, Method method, Args&&... args) {
            auto* self = static_cast<Derived*>(this);
            auto [needs_sched, future] = actor_zeta::send(self, method, std::forward<Args>(args)...);
            if (needs_sched && sched != nullptr) {
                sched->enqueue(self);
            }
            return std::move(future);
        }
    };
} // namespace otterstax::backends
