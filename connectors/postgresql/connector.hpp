// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <components/log/log.hpp>

#include <libpq-fe.h>

#include <boost/asio.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include "types.hpp"
#include "utility/asio_error.hpp"
#include "utility/function_ref.hpp"
#include "utility/tracy_profiler.hpp"
#include "utility/wait_barrier.hpp"
#include <integration/cpp/otterbrix.hpp>

#include <atomic>
#include <chrono>
#include <concepts>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <string>

namespace pg {
    namespace asio = boost::asio;
    using asio::awaitable;
    using asio::co_spawn;
    using asio::use_awaitable;
    using components::vector::data_chunk_t;

    // RAII wrapper for PGresult
    struct PGResultDeleter {
        void operator()(PGresult* res) const noexcept {
            if (res)
                PQclear(res);
        }
    };
    using PGResultPtr = std::unique_ptr<PGresult, PGResultDeleter>;

    // RAII wrapper for PGconn
    struct PGConnDeleter {
        void operator()(PGconn* conn) const noexcept {
            if (conn)
                PQfinish(conn);
        }
    };
    using PGConnPtr = std::unique_ptr<PGconn, PGConnDeleter>;

    enum class stream_step_t : std::uint8_t
    {
        keep_going,
        stop_cancel,
        stop_error
    };

    enum class stream_outcome_t : std::uint8_t
    {
        eof,
        cancelled,
        timed_out,
        error,
        unsupported
    };

    struct stream_result_t {
        stream_outcome_t outcome{stream_outcome_t::eof};
        core::error_t error{core::error_t::no_error()};
        bool connection_dropped{false};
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
        virtual connect_params params() const noexcept = 0;
        virtual void close() = 0;
        virtual core::error_t connect() = 0;
        virtual bool isConnected() = 0;
        virtual core::error_t tryReconnect() = 0;
        virtual bool isClosed() const noexcept = 0;
        virtual std::string alias() const noexcept = 0;
        // Aborts the statement this connector runs, from any thread (the backend agent's cancel at
        // shutdown): the connection's socket is shut down, so the blocking PQexec returns its
        // "server closed the connection" error at once whatever state the server is in, and the
        // connector refuses every later statement. Never blocks. The server notices the closed
        // client when it next writes to it (or at client_connection_check_interval) and ends the
        // statement then. The default does nothing: a connector that cannot abort (a test stub) lets
        // its statement finish.
        virtual void cancel() noexcept {}
        virtual void set_connect_timeout(std::chrono::milliseconds) noexcept {}
        virtual void set_statement_timeout(std::chrono::milliseconds) noexcept {}
        virtual std::chrono::milliseconds statement_timeout() const noexcept { return std::chrono::milliseconds{0}; }
        virtual bool last_error_timed_out() const noexcept { return false; }

        // Streams single-row PGresult slices via PQsetSingleRowMode; returns unsupported on mocks.
        virtual stream_result_t streamQuery(std::string_view,
                                            bool,
                                            std::chrono::steady_clock::time_point,
                                            otterstax::function_ref_t<bool()>,
                                            otterstax::function_ref_t<stream_step_t(PGresult*)>) {
            return stream_result_t{stream_outcome_t::unsupported, core::error_t::no_error(), false};
        }

        virtual asio::awaitable<core::result_wrapper_t<std::unique_ptr<data_chunk_t>>>
        runQuery(std::string_view query,
                 otterstax::function_ref_t<std::unique_ptr<data_chunk_t>(PGresult*)> handler) = 0;
        virtual asio::awaitable<core::result_wrapper_t<int64_t>>
        runQuery(std::string_view query, otterstax::function_ref_t<int64_t(PGresult*)> handler) = 0;
        virtual asio::awaitable<core::error_t>
        runQuery(std::string_view query, otterstax::function_ref_t<otterstax::asio_error_t(PGresult*)> handler) = 0;
    };

    class Connector : public IConnector {
    public:
        Connector(std::pmr::memory_resource* resource, connect_params params, std::string alias = "");
        Status status() const noexcept override;
        connect_params params() const noexcept override;
        void close() override;
        ~Connector() override;
        core::error_t connect() override;
        bool isConnected() override;
        core::error_t tryReconnect() override;
        bool isClosed() const noexcept override;
        std::string alias() const noexcept override;
        void cancel() noexcept override;
        void set_connect_timeout(std::chrono::milliseconds timeout) noexcept override;
        void set_statement_timeout(std::chrono::milliseconds timeout) noexcept override {
            statement_timeout_ = timeout;
        }
        std::chrono::milliseconds statement_timeout() const noexcept override { return statement_timeout_; }
        bool last_error_timed_out() const noexcept override { return last_timed_out_; }

        stream_result_t streamQuery(std::string_view query,
                                    bool in_transaction,
                                    std::chrono::steady_clock::time_point deadline,
                                    otterstax::function_ref_t<bool()> should_cancel,
                                    otterstax::function_ref_t<stream_step_t(PGresult*)> on_result) override;

        asio::awaitable<core::result_wrapper_t<std::unique_ptr<data_chunk_t>>>
        runQuery(std::string_view query,
                 otterstax::function_ref_t<std::unique_ptr<data_chunk_t>(PGresult*)> handler) override {
            return runQuery_(query, handler);
        }
        asio::awaitable<core::result_wrapper_t<int64_t>>
        runQuery(std::string_view query, otterstax::function_ref_t<int64_t(PGresult*)> handler) override {
            return runQuery_(query, handler);
        }
        asio::awaitable<core::error_t>
        runQuery(std::string_view query,
                 otterstax::function_ref_t<otterstax::asio_error_t(PGresult*)> handler) override {
            return runQuery_(query, handler);
        }

    private:
        log_t log_;

        // The backend's verdict on a statement, classified by SQLSTATE (errors.hpp)
        // and carrying the server message so the frontend can show what the server
        // said.
        core::error_t query_error(const PGresult* result, std::string_view query) const;
        core::error_t connection_error(std::string_view what) const;

        template<typename Callable>
            requires std::invocable<Callable, PGresult*>
        asio::awaitable<otterstax::query_result_t<std::invoke_result_t<Callable, PGresult*>>>
        runQuery_(std::string_view query, Callable handler) {
            OTX_ZONE_N("pg::Connector::runQuery");
            using result_t = std::invoke_result_t<Callable, PGresult*>;
            if (cancelled_.load(std::memory_order_acquire)) {
                co_return connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled");
            }
            if (status_ != Status::Connected) {
                std::string err = "[Run query] Connector with alias: " + alias_ + " is not connected";
                log_->error(err);
                co_return connection_error(err);
            }

            // Check connection status
            if (PQstatus(conn_.get()) != CONNECTION_OK) {
                std::string err = "[Run query] Connector with alias: " + alias_ + " connection check failed";
                log_->error(err);
                co_return connection_error(err);
            }

            log_->debug("Alias: {} query: {}", alias_, query);

            auto executed = exec_with_deadline(query, statement_timeout_);
            if (executed.has_error()) {
                co_return executed.error();
            }
            PGResultPtr result = std::move(executed.value());

            ExecStatusType status = PQresultStatus(result.get());
            if (status != PGRES_TUPLES_OK && status != PGRES_COMMAND_OK) {
                co_return query_error(result.get(), query);
            }

            co_return otterstax::as_query_result<result_t>(handler(result.get()));
        }

    private:
        // Replaces conn_ (and frees the one it held) under conn_mutex_, which cancel() takes to read
        // the socket: the PGconn cancel() reaches is never one being freed.
        void replace_connection(PGConnPtr next) noexcept;
        core::result_wrapper_t<PGResultPtr> exec_with_deadline(std::string_view query,
                                                               std::chrono::milliseconds timeout);
        void cancel_on_server_best_effort() noexcept;

        std::pmr::memory_resource* resource_;
        std::mutex conn_mutex_;
        std::atomic<bool> cancelled_{false};
        bool last_timed_out_{false};
        std::chrono::milliseconds connect_timeout_{10'000};
        std::chrono::milliseconds statement_timeout_{90'000};
        PGConnPtr conn_;
        connect_params params_;
        Status status_;
        std::string alias_;
    };

    // Stateless connector factory: a plain function pointer (NOT std::function),
    // so production passes &make_pg_connector and tests pass their own free
    // function. The leading memory_resource owns every core::error_t message the
    // connector produces on the io thread.
    using connector_factory = std::unique_ptr<IConnector> (*)(std::pmr::memory_resource*, connect_params, std::string);

    // The real connector, as production builds it (backend_manager_t's default factory).
    std::unique_ptr<IConnector>
    make_pg_connector(std::pmr::memory_resource* resource, connect_params params, std::string alias);
} // namespace pg
