// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <components/log/log.hpp>

#include <boost/asio.hpp>
#include <boost/mysql.hpp>
#include <boost/mysql/any_address.hpp>
#include <boost/mysql/any_connection.hpp>
#include <boost/mysql/diagnostics.hpp>
#include <boost/mysql/error_with_diagnostics.hpp>
#include <boost/mysql/execution_state.hpp>
#include <boost/mysql/pipeline.hpp>
#include <boost/mysql/results.hpp>
#include <boost/mysql/statement.hpp>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancel_after.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include "utility/asio_error.hpp"
#include "utility/function_ref.hpp"
#include "utility/tracy_profiler.hpp"
#include "utility/wait_barrier.hpp"
#include <integration/cpp/otterbrix.hpp>

#include <atomic>
#include <concepts>
#include <coroutine>
#include <exception>
#include <memory>
#include <memory_resource>
#include <optional>
#include <string>
#include <vector>

namespace mysql {
    namespace bm = boost::mysql;
    namespace asio = boost::asio;
    using asio::awaitable;
    using asio::co_spawn;
    using asio::use_awaitable;
    using components::vector::data_chunk_t;

    enum class Status
    {
        Created,
        Connected,
        Disconnected,
        Working,
        Closed
    };

    struct stream_verdict_t {
        core::error_t error{core::error_t::no_error()};
        bool force_reset{false};
    };

    struct stream_callbacks_t {
        otterstax::function_ref_t<stream_verdict_t(bm::metadata_collection_view)> on_meta;
        otterstax::function_ref_t<stream_verdict_t(bm::rows_view)> on_rows;
        otterstax::function_ref_t<bool()> is_cancelled;
    };

    // Every failure a connector can report travels as a core::error_t value:
    // connect()/tryReconnect() return it, and each runQuery overload resolves to
    // the marshaled outcome of its handler (see otterstax::query_result_t).
    // runQuery takes the handler as a non-owning otterstax::function_ref_t: the
    // callable must outlive the returned awaitable. The backend agent (backend_agent.hpp)
    // binds the copy otterstax::run_with_owned_handler keeps in its frame.
    class IConnector {
    public:
        virtual ~IConnector() = default;
        virtual Status status() const noexcept = 0;
        virtual bm::connect_params params() const noexcept = 0;
        virtual void close() = 0;
        virtual core::error_t connect() = 0;
        virtual bool isConnected() = 0;
        virtual core::error_t tryReconnect() = 0;
        virtual bool isClosed() const noexcept = 0;
        virtual std::string alias() const noexcept = 0;
        // Aborts the statement this connector runs, from any thread (the backend agent's cancel at
        // shutdown): the running operation — a statement, or the connect of a (re)connect, whose
        // attempts stop too — is cancelled on the connection's strand and completes with io_error, and
        // the connector refuses every later statement and connect — a cancelled Boost.MySQL
        // connection is unusable. Never blocks. The default does nothing: a connector that cannot
        // abort (a test stub) lets its statement finish.
        virtual void cancel() noexcept {}
        virtual void set_connect_timeout(std::chrono::milliseconds) noexcept {}
        virtual void set_statement_timeout(std::chrono::milliseconds) noexcept {}
        virtual std::chrono::milliseconds statement_timeout() const noexcept { return std::chrono::milliseconds{0}; }
        virtual void set_connection_id(std::uint64_t) noexcept {}
        virtual bool last_error_timed_out() const noexcept { return false; }
        virtual bool supports_stream() const noexcept { return false; }

        virtual asio::awaitable<core::result_wrapper_t<std::unique_ptr<data_chunk_t>>>
        runQuery(std::string_view query,
                 otterstax::function_ref_t<std::unique_ptr<data_chunk_t>(const boost::mysql::results&)> handler) = 0;
        virtual asio::awaitable<core::result_wrapper_t<int64_t>>
        runQuery(std::string_view query, otterstax::function_ref_t<int64_t(const boost::mysql::results&)> handler) = 0;
        virtual asio::awaitable<core::error_t>
        runQuery(std::string_view query,
                 otterstax::function_ref_t<otterstax::asio_error_t(const boost::mysql::results&)> handler) = 0;
        virtual asio::awaitable<core::error_t> streamQuery(std::string_view, bool, stream_callbacks_t) {
            co_return core::error_t{core::error_code_t::unimplemented_yet,
                                    std::pmr::string{"streaming query is not supported by this connector"}};
        }
    };

    class Connector : public IConnector {
    public:
        Connector(std::pmr::memory_resource* resource,
                  asio::io_context& io_ctx,
                  bm::connect_params params,
                  std::string alias = "");
        Status status() const noexcept override;
        bm::connect_params params() const noexcept override;
        void close() override;
        ~Connector() override;
        core::error_t connect() override;
        bool isConnected() override;
        core::error_t tryReconnect() override;
        bool isClosed() const noexcept override;
        std::string alias() const noexcept override;
        void cancel() noexcept override;
        void set_connect_timeout(std::chrono::milliseconds timeout) noexcept override { connect_timeout_ = timeout; }
        void set_statement_timeout(std::chrono::milliseconds timeout) noexcept override {
            statement_timeout_ = timeout;
        }
        std::chrono::milliseconds statement_timeout() const noexcept override { return statement_timeout_; }
        void set_connection_id(std::uint64_t id) noexcept override { connection_id_ = id; }
        bool last_error_timed_out() const noexcept override { return last_timed_out_; }
        bool supports_stream() const noexcept override { return true; }

        asio::awaitable<core::result_wrapper_t<std::unique_ptr<data_chunk_t>>> runQuery(
            std::string_view query,
            otterstax::function_ref_t<std::unique_ptr<data_chunk_t>(const boost::mysql::results&)> handler) override {
            return runQuery_(query, handler);
        }
        asio::awaitable<core::result_wrapper_t<int64_t>>
        runQuery(std::string_view query,
                 otterstax::function_ref_t<int64_t(const boost::mysql::results&)> handler) override {
            return runQuery_(query, handler);
        }
        asio::awaitable<core::error_t>
        runQuery(std::string_view query,
                 otterstax::function_ref_t<otterstax::asio_error_t(const boost::mysql::results&)> handler) override {
            return runQuery_(query, handler);
        }
        asio::awaitable<core::error_t>
        streamQuery(std::string_view query, bool in_transaction, stream_callbacks_t callbacks) override;

    private:
        log_t log_;

        // Connect with a hard per-attempt deadline. The plain sync
        // connect(params, ec, diag) performs blocking socket I/O on the calling
        // thread with NO timeout: pointed at a non-MySQL server (e.g.
        // PostgreSQL on 5432) both sides wait for the other's first packet and
        // the call blocks until the remote auth timeout closes the socket —
        // freezing the startup thread for minutes. asyncConnect_ runs the async
        // op under asio::cancel_after on the connection's strand and this
        // wrapper runs the connection's io_context on the calling thread until
        // its marshaled outcome (spawn_marshaled) is ready, so the verdict —
        // success, the driver's error, operation_aborted on timeout — always
        // arrives as a value, never as an exception.
        //
        // The strand is load-bearing. conn_ lives on an io_context more than
        // one thread may run (a test's pool), and asio::cancel_after (boost 1.88,
        // asio/detail/timed_cancel_op.hpp) completes through TWO handlers that
        // share a ref_count of 2: the operation's handle_op does
        // `timer_.cancel(); release();`, the cancelled timer's handle_timer
        // does `complete();`, and only the decrement that reaches zero invokes
        // the final handler — release() destroys it WITHOUT invoking. Both run
        // on the final handler's associated executor. With use_future on the
        // bare io_context that was any pool thread, so handle_timer could run
        // between cancel() and release(): complete() took 2->1 (no call),
        // release() took 1->0 (destroy) — the promise died unfulfilled and
        // get() threw broken_promise on the startup thread, i.e.
        // std::terminate at server start, on every connect that beat the
        // deadline. A use_awaitable coroutine spawned on the strand makes the
        // strand the associated executor of both handlers, so they run one
        // after the other. tests/unit/utility/test_mysql_connector.cpp pins it.
        core::error_t connectWithTimeout(boost::mysql::diagnostics& diag);

        // The connect itself: one async_connect under the deadline, awaited on
        // the connection's strand (strand_). On failure the error is io_error carrying
        // ec.message(); `diag` (the caller's) carries the server message. No
        // Tracy zone: the coroutine suspends at its co_await and resumes inside
        // connectWithTimeout's run_one_for (or on a test's pool thread).
        asio::awaitable<core::error_t> asyncConnect_(boost::mysql::diagnostics& diag);
        asio::awaitable<core::error_t> asyncPing_(boost::mysql::diagnostics& diag);
        asio::awaitable<std::optional<core::error_t>>
        streamOnStrand_(std::string query, bool in_transaction, stream_callbacks_t callbacks);
        void cancel_on_server_best_effort() noexcept;
        void reset_connection_on_strand() noexcept;

        // The backend's verdict on a statement, classified (errors.hpp) and carrying
        // the server message so the frontend can show what the server said.
        core::error_t query_error(const boost::system::error_code& ec,
                                  const boost::mysql::diagnostics& diag,
                                  std::string_view query) const;
        core::error_t connection_error(std::string_view what) const;

        // What cancel() reaches a running statement through. `signal` is touched on the connection's
        // strand only (the statement binds its slot there, cancel() posts the emission there);
        // `requested` is what a statement checks before each operation, so a cancel that lands
        // between two operations is not missed. Shared with the posted emission, which may run after
        // the connector is gone.
        struct cancel_state_t {
            std::atomic<bool> requested{false};
            asio::cancellation_signal signal;
        };

        core::error_t cancelled_error() const;

        // The statement runs on the connection's strand (cancel() delivers its signal there): the
        // caller's coroutine, spawned on the io_context, awaits it. strand_, never
        // conn_.get_executor(): a reconnect replaces the stream that executor is read from.
        template<typename Callable>
            requires std::invocable<Callable, const boost::mysql::results&>
        asio::awaitable<otterstax::query_result_t<std::invoke_result_t<Callable, const boost::mysql::results&>>>
        runQuery_(std::string_view query, Callable handler) {
            // optional: co_spawn's completion value must be default-constructible, and the outcome
            // (core::error_t inside) is not. It always holds a value once the statement returned.
            auto outcome = co_await asio::co_spawn(strand_,
                                                   runOnStrand_(std::string{query}, std::move(handler)),
                                                   asio::use_awaitable);
            co_return std::move(*outcome);
        }

        template<typename Callable>
            requires std::invocable<Callable, const boost::mysql::results&>
        asio::awaitable<
            std::optional<otterstax::query_result_t<std::invoke_result_t<Callable, const boost::mysql::results&>>>>
        runOnStrand_(std::string query, Callable handler) {
            using result_t = std::invoke_result_t<Callable, const boost::mysql::results&>;
            last_timed_out_ = false;
            // No Tracy zone: this coroutine crosses io_context threads at every
            // co_await, so a zone opened here would be closed on another thread.
            if (status_ != Status::Connected) {
                std::string err = "[Run query] Connector with alias: " + alias_ + " is not connected";
                log_->error(err);
                co_return connection_error(err);
            }
            const bool bounded = statement_timeout_.count() > 0;
            const auto deadline = std::chrono::steady_clock::now() + statement_timeout_;
            auto remaining = [&]() -> std::chrono::milliseconds {
                const auto left =
                    std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
                return left.count() > 0 ? left : std::chrono::milliseconds{0};
            };
            auto handle_timeout = [&]() -> core::error_t {
                last_timed_out_ = true;
                cancel_on_server_best_effort();
                reset_connection_on_strand();
                std::string err = "[Run query] Alias: " + alias_ + " statement timed out after " +
                                  std::to_string(statement_timeout_.count()) + " ms";
                log_->error(err);
                return connection_error(err);
            };
            // Every operation binds the cancel signal's slot; a terminal cancellation leaves the
            // connection unusable, which is why a cancelled connector refuses what follows.
            auto cancellable = [this](boost::system::error_code& ec) {
                return asio::bind_cancellation_slot(cancel_->signal.slot(),
                                                    asio::redirect_error(asio::use_awaitable, ec));
            };
            boost::system::error_code ec;
            bm::diagnostics diag;
            if (cancel_->requested.load(std::memory_order_acquire)) {
                co_return cancelled_error();
            }

            log_->debug("Alias: {} query: {}", alias_, query);
            bm::statement statement;
            if (bounded) {
                const auto left = remaining();
                if (left.count() == 0) {
                    co_return handle_timeout();
                }
                statement =
                    co_await conn_.async_prepare_statement(query, diag, asio::cancel_after(left, cancellable(ec)));
            } else {
                statement = co_await conn_.async_prepare_statement(query, diag, cancellable(ec));
            }
            if (cancel_->requested.load(std::memory_order_acquire)) {
                co_return cancelled_error();
            }
            if (ec) {
                if (bounded && (ec == asio::error::operation_aborted || remaining().count() == 0)) {
                    co_return handle_timeout();
                }
                co_return query_error(ec, diag, query);
            }

            bm::pipeline_request pipeline;
            pipeline.add_execute(statement).add_close_statement(statement);
            std::vector<bm::stage_response> stages;
            if (bounded) {
                const auto left = remaining();
                if (left.count() == 0) {
                    co_return handle_timeout();
                }
                co_await conn_.async_run_pipeline(pipeline, stages, diag, asio::cancel_after(left, cancellable(ec)));
            } else {
                co_await conn_.async_run_pipeline(pipeline, stages, diag, cancellable(ec));
            }
            if (cancel_->requested.load(std::memory_order_acquire)) {
                co_return cancelled_error();
            }
            if (ec) {
                if (bounded && (ec == asio::error::operation_aborted || remaining().count() == 0)) {
                    co_return handle_timeout();
                }
                const bm::stage_response* executed = stages.empty() ? nullptr : &stages.front();
                co_return query_error(ec, (executed && executed->error()) ? executed->diag() : diag, query);
            }

            const bm::stage_response& executed = stages.front();
            co_return otterstax::as_query_result<result_t>(handler(executed.as_results()));
        }

    private:
        std::pmr::memory_resource* resource_;
        // The connection's strand, kept apart from conn_: cancel() posts to it from another thread,
        // while a (re)connect on the agent's thread replaces the stream conn_.get_executor() reads.
        asio::strand<asio::io_context::executor_type> strand_;
        bm::any_connection conn_;
        std::shared_ptr<cancel_state_t> cancel_{std::make_shared<cancel_state_t>()};
        bm::connect_params params_;
        std::chrono::milliseconds connect_timeout_{10'000};
        std::chrono::milliseconds statement_timeout_{90'000};
        std::optional<std::uint64_t> connection_id_;
        bool last_timed_out_{false};
        Status status_;
        std::mutex mutex_;
        std::string alias_;
    };

    // Stateless connector factory: a plain function pointer (NOT std::function), so
    // production passes &make_mysql_connector and tests pass their own free
    // function. The leading memory_resource owns every core::error_t message the
    // connector produces on the io thread.
    using connector_factory = std::unique_ptr<IConnector> (*)(std::pmr::memory_resource*,
                                                              asio::io_context&,
                                                              bm::connect_params,
                                                              std::string);

    // The real connector, as production builds it (backend_manager_t's default factory).
    std::unique_ptr<IConnector> make_mysql_connector(std::pmr::memory_resource* resource,
                                                     asio::io_context& io_ctx,
                                                     bm::connect_params params,
                                                     std::string alias);
} // namespace mysql
