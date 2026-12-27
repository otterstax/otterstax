// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "connector.hpp"

#include "errors.hpp"
#include "utility/logger.hpp"
#include "utility/tracy_profiler.hpp"
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>

namespace pg {
    Connector::Connector(std::pmr::memory_resource* resource, connect_params params, std::string alias)
        : log_(get_logger(logger_tag::CONNECTOR))
        , resource_(resource)
        , conn_(nullptr)
        , params_{std::move(params)}
        , status_{Status::Created}
        , alias_{std::move(alias)} {
        assert(log_.is_valid());
        assert(resource_ != nullptr);
    }

    connect_params Connector::params() const noexcept { return params_; }

    Status Connector::status() const noexcept { return status_; }

    void Connector::close() {
        OTX_ZONE_N("pg::Connector::close");
        log_->debug("Alias: {} close connection", alias_);
        if (status_ != Status::Connected) {
            return;
        }
        replace_connection(nullptr);
        status_ = Status::Closed;
    }

    void Connector::replace_connection(PGConnPtr next) noexcept {
        std::lock_guard guard(conn_mutex_);
        conn_ = std::move(next);
    }

    void Connector::cancel() noexcept {
        OTX_ZONE_N("pg::Connector::cancel");
        cancelled_.store(true, std::memory_order_release);
        std::lock_guard guard(conn_mutex_);
        if (!conn_) {
            return;
        }
        // shutdown(2), not close(2): the descriptor stays libpq's (PQfinish closes it), so it cannot
        // be reused under the thread blocked in PQexec, which wakes up to the EOF.
        if (const int socket = PQsocket(conn_.get()); socket >= 0) {
            ::shutdown(socket, SHUT_RDWR);
        }
    }

    Connector::~Connector() { close(); }

    core::error_t Connector::query_error(const PGresult* result, std::string_view query) const {
        const char* sqlstate = PQresultErrorField(result, PG_DIAG_SQLSTATE);
        const char* message = PQresultErrorMessage(result);
        const std::string_view state = sqlstate ? sqlstate : "";
        std::string what = "[Run query] Alias: " + alias_ + " query [" + std::string(query) + "] failed";
        if (!state.empty()) {
            what += " (SQLSTATE " + std::string(state) + ")";
        }
        what += ": ";
        what += message ? message : "no server message";
        log_->error(what);
        return core::error_t(classify_sqlstate(state), std::pmr::string{what.c_str(), resource_});
    }

    core::error_t Connector::connection_error(std::string_view what) const {
        return core::error_t(core::error_code_t::io_error, std::pmr::string{what.data(), what.size(), resource_});
    }

    void Connector::set_connect_timeout(std::chrono::milliseconds timeout) noexcept {
        connect_timeout_ = timeout;
        const auto secs = std::chrono::ceil<std::chrono::seconds>(timeout).count();
        params_.connect_timeout_s = static_cast<std::uint32_t>(std::max<std::int64_t>(1, secs));
    }

    void Connector::cancel_on_server_best_effort() noexcept {
        // libpq 15's PQcancel() opens a blocking TCP connection with no timeout of its own,
        // which would freeze the backends worker thread against a blackholed server.
        // Instead, read the backend PID and send SELECT pg_cancel_backend(pid) over a
        // non-blocking PQconnectStart + poll() connection capped at min(connect_timeout_, 500ms).
        int pid = 0;
        {
            std::lock_guard guard(conn_mutex_);
            if (conn_) {
                pid = PQbackendPID(conn_.get());
            }
        }
        if (pid <= 0 || cancelled_.load(std::memory_order_acquire)) {
            return;
        }
        try {
            const auto budget = std::min(connect_timeout_, std::chrono::milliseconds{500});
            const auto deadline = std::chrono::steady_clock::now() + budget;
            auto rem_ms = [&]() -> int {
                const auto left =
                    std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
                return left.count() > 0 ? static_cast<int>(left.count()) : 0;
            };
            PGConnPtr c(PQconnectStart(params_.connection_string().c_str()));
            if (!c || PQstatus(c.get()) == CONNECTION_BAD) {
                return;
            }
            for (;;) {
                const auto st = PQconnectPoll(c.get());
                if (st == PGRES_POLLING_OK) {
                    break;
                }
                if (st == PGRES_POLLING_FAILED) {
                    return;
                }
                const int wait = rem_ms();
                if (wait <= 0) {
                    return;
                }
                const int fd = PQsocket(c.get());
                if (fd < 0) {
                    return;
                }
                pollfd pfd{fd, static_cast<short>(st == PGRES_POLLING_WRITING ? POLLOUT : POLLIN), 0};
                if (::poll(&pfd, 1, wait) <= 0) {
                    return;
                }
            }
            if (PQsetnonblocking(c.get(), 1) != 0) {
                return;
            }
            const std::string sql = "SELECT pg_cancel_backend(" + std::to_string(pid) + ")";
            if (PQsendQuery(c.get(), sql.c_str()) == 0) {
                return;
            }
            const int fd = PQsocket(c.get());
            while (PQflush(c.get()) == 1) {
                const int wait = rem_ms();
                if (wait <= 0) {
                    return;
                }
                pollfd pfd{fd, static_cast<short>(POLLOUT | POLLIN), 0};
                if (::poll(&pfd, 1, wait) <= 0) {
                    return;
                }
                if (pfd.revents & POLLIN) {
                    PQconsumeInput(c.get());
                }
            }
            while (PQisBusy(c.get()) == 1) {
                const int wait = rem_ms();
                if (wait <= 0) {
                    return;
                }
                pollfd pfd{fd, POLLIN, 0};
                if (::poll(&pfd, 1, wait) <= 0) {
                    return;
                }
                if (PQconsumeInput(c.get()) == 0) {
                    return;
                }
            }
            while (PGresult* r = PQgetResult(c.get())) {
                PQclear(r);
            }
        } catch (...) {
        }
    }

    core::result_wrapper_t<PGResultPtr> Connector::exec_with_deadline(std::string_view query,
                                                                      std::chrono::milliseconds timeout) {
        OTX_ZONE_N("pg::Connector::exec_with_deadline");
        last_timed_out_ = false;
        PGconn* raw = conn_.get();
        if (!raw || PQstatus(raw) != CONNECTION_OK) {
            status_ = Status::Disconnected;
            return connection_error("[Run query] Connector with alias: " + alias_ + " connection check failed");
        }
        if (PQsetnonblocking(raw, 1) != 0) {
            return connection_error("[Run query] Alias: " + alias_ + " failed to set non-blocking mode");
        }

        const bool bounded = timeout.count() > 0;
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        auto remaining_ms = [&]() -> int {
            if (!bounded) {
                return 100;
            }
            const auto left =
                std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
            if (left.count() <= 0) {
                return 0;
            }
            return static_cast<int>(std::min<std::int64_t>(left.count(), 100));
        };
        auto handle_timeout = [&]() -> core::error_t {
            last_timed_out_ = true;
            cancel_on_server_best_effort();
            replace_connection(nullptr);
            status_ = Status::Disconnected;
            std::string err = "[Run query] Alias: " + alias_ + " statement timed out after " +
                              std::to_string(timeout.count()) + " ms";
            log_->error(err);
            return connection_error(err);
        };

        const std::string sql{query};
        if (PQsendQuery(raw, sql.c_str()) == 0) {
            std::string err =
                "[Run query] Alias: " + alias_ + " PQsendQuery failed: " + std::string(PQerrorMessage(raw));
            log_->error(err);
            if (PQstatus(raw) != CONNECTION_OK) {
                status_ = Status::Disconnected;
            }
            return connection_error(err);
        }

        const int fd = PQsocket(raw);
        if (fd < 0) {
            status_ = Status::Disconnected;
            return connection_error("[Run query] Alias: " + alias_ + " invalid socket");
        }

        for (;;) {
            if (cancelled_.load(std::memory_order_acquire)) {
                return connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled");
            }
            const int flushed = PQflush(raw);
            if (flushed == 0) {
                break;
            }
            if (flushed < 0) {
                std::string err =
                    "[Run query] Alias: " + alias_ + " PQflush failed: " + std::string(PQerrorMessage(raw));
                log_->error(err);
                status_ = Status::Disconnected;
                return connection_error(err);
            }
            const int wait_ms = remaining_ms();
            if (bounded && wait_ms == 0) {
                return handle_timeout();
            }
            pollfd pfd{fd, static_cast<short>(POLLOUT | POLLIN), 0};
            const int pr = ::poll(&pfd, 1, wait_ms);
            if (pr < 0 && errno != EINTR) {
                status_ = Status::Disconnected;
                return connection_error("[Run query] Alias: " + alias_ + " poll failed during flush");
            }
            if (pr > 0 && (pfd.revents & POLLIN)) {
                if (PQconsumeInput(raw) == 0) {
                    std::string err =
                        "[Run query] Alias: " + alias_ + " query failed: " + std::string(PQerrorMessage(raw));
                    log_->error(err);
                    status_ = Status::Disconnected;
                    return connection_error(err);
                }
            }
        }

        PGResultPtr final_result;
        for (;;) {
            if (cancelled_.load(std::memory_order_acquire)) {
                return connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled");
            }
            while (PQisBusy(raw) == 1) {
                if (cancelled_.load(std::memory_order_acquire)) {
                    return connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled");
                }
                const int wait_ms = remaining_ms();
                if (bounded && wait_ms == 0) {
                    return handle_timeout();
                }
                pollfd pfd{fd, POLLIN, 0};
                const int pr = ::poll(&pfd, 1, wait_ms);
                if (pr < 0) {
                    if (errno == EINTR) {
                        continue;
                    }
                    status_ = Status::Disconnected;
                    return connection_error("[Run query] Alias: " + alias_ + " poll failed while waiting for result");
                }
                if (pr == 0) {
                    if (bounded && std::chrono::steady_clock::now() >= deadline) {
                        return handle_timeout();
                    }
                    continue;
                }
                if (PQconsumeInput(raw) == 0) {
                    std::string err = "[Run query] Alias: " + alias_ + " query [" + sql +
                                      "] failed: " + std::string(PQerrorMessage(raw));
                    log_->error(err);
                    status_ = Status::Disconnected;
                    return connection_error(err);
                }
            }
            PGResultPtr next(PQgetResult(raw));
            if (!next) {
                break;
            }
            // Keep an error result if any, otherwise the latest result (matches PQexec semantics).
            if (!final_result || PQresultStatus(final_result.get()) != PGRES_FATAL_ERROR) {
                final_result = std::move(next);
            }
        }

        if (!final_result) {
            std::string err =
                "[Run query] Alias: " + alias_ + " query [" + sql + "] failed: " + std::string(PQerrorMessage(raw));
            log_->error(err);
            if (PQstatus(raw) != CONNECTION_OK) {
                status_ = Status::Disconnected;
            }
            return connection_error(err);
        }
        return final_result;
    }

    stream_result_t Connector::streamQuery(std::string_view query,
                                           bool in_transaction,
                                           std::chrono::steady_clock::time_point deadline,
                                           otterstax::function_ref_t<bool()> should_cancel,
                                           otterstax::function_ref_t<stream_step_t(PGresult*)> on_result) {
        OTX_ZONE_N("pg::Connector::streamQuery");
        last_timed_out_ = false;
        if (cancelled_.load(std::memory_order_acquire)) {
            return {stream_outcome_t::cancelled,
                    connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled"),
                    false};
        }
        PGconn* raw = conn_.get();
        if (status_ != Status::Connected || !raw || PQstatus(raw) != CONNECTION_OK) {
            status_ = Status::Disconnected;
            return {stream_outcome_t::error,
                    connection_error("[Run query] Connector with alias: " + alias_ + " connection check failed"),
                    true};
        }
        if (PQsetnonblocking(raw, 1) != 0) {
            return {stream_outcome_t::error,
                    connection_error("[Run query] Alias: " + alias_ + " failed to set non-blocking mode"),
                    false};
        }

        // Sample PQtransactionStatus before PQsendQuery: it reports PQTRANS_ACTIVE during any running query.
        const bool preserve_connection = in_transaction || PQtransactionStatus(raw) != PQTRANS_IDLE;
        const bool bounded = deadline != std::chrono::steady_clock::time_point::max();
        auto remaining_ms = [&]() -> int {
            if (!bounded) {
                return 100;
            }
            const auto left =
                std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
            if (left.count() <= 0) {
                return 0;
            }
            return static_cast<int>(std::min<std::int64_t>(left.count(), 100));
        };
        auto drop_connection = [&]() noexcept {
            replace_connection(nullptr);
            status_ = Status::Disconnected;
        };
        auto handle_timeout = [&]() -> stream_result_t {
            last_timed_out_ = true;
            cancel_on_server_best_effort();
            drop_connection();
            std::string err = "[Run query] Alias: " + alias_ + " stream timed out";
            log_->error(err);
            return {stream_outcome_t::timed_out, connection_error(err), true};
        };

        log_->debug("Alias: {} stream query: {}", alias_, query);
        const std::string sql{query};
        if (PQsendQuery(raw, sql.c_str()) == 0) {
            std::string err =
                "[Run query] Alias: " + alias_ + " PQsendQuery failed: " + std::string(PQerrorMessage(raw));
            log_->error(err);
            if (PQstatus(raw) != CONNECTION_OK) {
                status_ = Status::Disconnected;
            }
            return {stream_outcome_t::error, connection_error(err), PQstatus(raw) != CONNECTION_OK};
        }
        if (PQsetSingleRowMode(raw) == 0) {
            std::string err =
                "[Run query] Alias: " + alias_ + " PQsetSingleRowMode failed: " + std::string(PQerrorMessage(raw));
            log_->error(err);
            drop_connection();
            return {stream_outcome_t::error, connection_error(err), true};
        }

        const int fd = PQsocket(raw);
        if (fd < 0) {
            status_ = Status::Disconnected;
            return {stream_outcome_t::error, connection_error("[Run query] Alias: " + alias_ + " invalid socket"), true};
        }

        bool early_cancelled = false;
        bool handler_aborted = false;
        for (;;) {
            if (cancelled_.load(std::memory_order_acquire)) {
                return {stream_outcome_t::cancelled,
                        connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled"),
                        false};
            }
            if (!early_cancelled && !handler_aborted && should_cancel()) {
                early_cancelled = true;
                if (!preserve_connection) {
                    drop_connection();
                    return {stream_outcome_t::cancelled, core::error_t::no_error(), true};
                }
            }
            const int flushed = PQflush(raw);
            if (flushed == 0) {
                break;
            }
            if (flushed < 0) {
                std::string err =
                    "[Run query] Alias: " + alias_ + " PQflush failed: " + std::string(PQerrorMessage(raw));
                log_->error(err);
                status_ = Status::Disconnected;
                return {stream_outcome_t::error, connection_error(err), true};
            }
            const int wait_ms = remaining_ms();
            if (bounded && wait_ms == 0) {
                return handle_timeout();
            }
            pollfd pfd{fd, static_cast<short>(POLLOUT | POLLIN), 0};
            const int pr = ::poll(&pfd, 1, wait_ms);
            if (pr < 0 && errno != EINTR) {
                status_ = Status::Disconnected;
                return {stream_outcome_t::error,
                        connection_error("[Run query] Alias: " + alias_ + " poll failed during flush"),
                        true};
            }
            if (pr > 0 && (pfd.revents & POLLIN) && PQconsumeInput(raw) == 0) {
                std::string err =
                    "[Run query] Alias: " + alias_ + " query failed: " + std::string(PQerrorMessage(raw));
                log_->error(err);
                status_ = Status::Disconnected;
                return {stream_outcome_t::error, connection_error(err), true};
            }
        }

        core::error_t query_err = core::error_t::no_error();
        for (;;) {
            if (cancelled_.load(std::memory_order_acquire)) {
                return {stream_outcome_t::cancelled,
                        connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled"),
                        false};
            }
            if (handler_aborted && bounded && std::chrono::steady_clock::now() >= deadline) {
                return handle_timeout();
            }
            while (PQisBusy(raw) == 1) {
                if (cancelled_.load(std::memory_order_acquire)) {
                    return {stream_outcome_t::cancelled,
                            connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled"),
                            false};
                }
                if (!early_cancelled && !handler_aborted && should_cancel()) {
                    early_cancelled = true;
                    if (!preserve_connection) {
                        drop_connection();
                        return {stream_outcome_t::cancelled, core::error_t::no_error(), true};
                    }
                }
                const int wait_ms = remaining_ms();
                if (bounded && wait_ms == 0) {
                    return handle_timeout();
                }
                pollfd pfd{fd, POLLIN, 0};
                const int pr = ::poll(&pfd, 1, wait_ms);
                if (pr < 0) {
                    if (errno == EINTR) {
                        continue;
                    }
                    status_ = Status::Disconnected;
                    return {stream_outcome_t::error,
                            connection_error("[Run query] Alias: " + alias_ + " poll failed while waiting for result"),
                            true};
                }
                if (pr == 0) {
                    if (bounded && std::chrono::steady_clock::now() >= deadline) {
                        return handle_timeout();
                    }
                    continue;
                }
                if (PQconsumeInput(raw) == 0) {
                    std::string err = "[Run query] Alias: " + alias_ + " query [" + sql +
                                      "] failed: " + std::string(PQerrorMessage(raw));
                    log_->error(err);
                    status_ = Status::Disconnected;
                    return {stream_outcome_t::error, connection_error(err), true};
                }
            }

            // Always drain PQgetResult until nullptr per libpq protocol.
            PGResultPtr next(PQgetResult(raw));
            if (!next) {
                break;
            }
            const ExecStatusType st = PQresultStatus(next.get());
            if (st == PGRES_SINGLE_TUPLE || st == PGRES_TUPLES_OK) {
                if (!early_cancelled && !handler_aborted) {
                    const auto step = on_result(next.get());
                    if (step == stream_step_t::stop_cancel) {
                        early_cancelled = true;
                        if (!preserve_connection) {
                            drop_connection();
                            return {stream_outcome_t::cancelled, core::error_t::no_error(), true};
                        }
                    } else if (step == stream_step_t::stop_error) {
                        handler_aborted = true;
                        if (!preserve_connection) {
                            drop_connection();
                            return {stream_outcome_t::error, core::error_t::no_error(), true};
                        }
                    }
                }
            } else if (st == PGRES_FATAL_ERROR) {
                if (!query_err.contains_error()) {
                    query_err = query_error(next.get(), query);
                }
            } else if (st != PGRES_COMMAND_OK && st != PGRES_EMPTY_QUERY) {
                if (!query_err.contains_error()) {
                    query_err = connection_error("[Run query] Alias: " + alias_ + " unexpected result status: " +
                                                 std::string(PQresStatus(st)));
                }
            }
        }

        if (early_cancelled) {
            return {stream_outcome_t::cancelled, core::error_t::no_error(), false};
        }
        if (handler_aborted) {
            return {stream_outcome_t::error, core::error_t::no_error(), false};
        }
        if (query_err.contains_error()) {
            return {stream_outcome_t::error, std::move(query_err), false};
        }
        return {stream_outcome_t::eof, core::error_t::no_error(), false};
    }

    core::error_t Connector::connect() {
        OTX_ZONE_N("pg::Connector::connect");
        std::string conn_str = params_.connection_string();
        log_->debug("Alias: {} connecting with: host={} port={} dbname={}",
                    alias_,
                    params_.host,
                    params_.port,
                    params_.database);

        replace_connection(PGConnPtr(PQconnectdb(conn_str.c_str())));

        if (PQstatus(conn_.get()) != CONNECTION_OK) {
            std::string err = PQerrorMessage(conn_.get());
            log_->debug("Alias: {} connect failed: {}", alias_, err);
            return tryReconnect();
        }
        status_ = Status::Connected;
        log_->debug("Alias: {} connected successfully", alias_);
        return core::error_t::no_error();
    }

    bool Connector::isConnected() {
        OTX_ZONE_N("pg::Connector::isConnected");
        if (status_ != Status::Connected)
            return false;

        if (!conn_ || PQstatus(conn_.get()) != CONNECTION_OK) {
            status_ = Status::Disconnected;
            log_->debug("Alias: {} connection check failed", alias_);
            return false;
        }

        auto res = exec_with_deadline("SELECT 1", connect_timeout_);
        if (res.has_error() || !res.value() || PQresultStatus(res.value().get()) != PGRES_TUPLES_OK) {
            status_ = Status::Disconnected;
            log_->debug("Alias: {} Ping failed", alias_);
            return false;
        }
        return true;
    }

    core::error_t Connector::tryReconnect() {
        OTX_ZONE_N("pg::Connector::tryReconnect");
        if (status_ == Status::Connected) {
            return core::error_t::no_error();
        }
        status_ = Status::Disconnected;
        size_t attempts = 0;
        log_->debug("Alias: {} Try to reconnect (max_attempts={}, delay={}ms)",
                    alias_,
                    params_.max_reconnect_attempts,
                    params_.reconnect_delay_ms);

        std::string conn_str = params_.connection_string();

        do {
            log_->debug("Alias: {} Attempt: {}", alias_, attempts);
            replace_connection(PGConnPtr(PQconnectdb(conn_str.c_str())));

            if (PQstatus(conn_.get()) == CONNECTION_OK) {
                log_->debug("Alias: {} Reconnect success", alias_);
                status_ = Status::Connected;
                return core::error_t::no_error();
            }

            std::string err = PQerrorMessage(conn_.get());
            log_->debug("Alias: {} Reconnect attempt: {} failed: {}", alias_, attempts, err);
            ++attempts;
            std::this_thread::sleep_for(std::chrono::milliseconds(params_.reconnect_delay_ms));
        } while (attempts < params_.max_reconnect_attempts);

        std::string error =
            "[Connector] Alias: " + alias_ + " connect failed " + std::string(PQerrorMessage(conn_.get()));
        log_->error(error);
        return connection_error(error);
    }

    bool Connector::isClosed() const noexcept { return status_ == Status::Closed; }
    std::string Connector::alias() const noexcept { return alias_; }

    std::unique_ptr<IConnector>
    make_pg_connector(std::pmr::memory_resource* resource, connect_params params, std::string alias) {
        return std::make_unique<Connector>(resource, std::move(params), std::move(alias));
    }
} // namespace pg
