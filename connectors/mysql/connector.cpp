// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "connector.hpp"

#include "errors.hpp"
#include "utility/logger.hpp"
#include "utility/tracy_profiler.hpp"
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <tuple>

namespace bm = boost::mysql;
namespace asio = boost::asio;

namespace mysql {
    namespace {
        std::string to_std_string(bm::string_view text) { return std::string{text.data(), text.size()}; }
    } // namespace

    Connector::Connector(std::pmr::memory_resource* resource,
                         asio::io_context& io_ctx,
                         bm::connect_params params,
                         std::string alias)
        : log_(get_logger(logger_tag::CONNECTOR))
        , resource_(resource)
        // A strand over the io_context, not the bare io_context: it serializes the
        // two completion handlers of the deadline-bounded connect (see
        // connectWithTimeout), and a statement runs on it too (runQuery_), so
        // cancel() can emit its signal there.
        , strand_(asio::make_strand(io_ctx))
        , conn_(strand_)
        , params_{std::move(params)}
        , status_{Status::Created}
        , alias_{std::move(alias)} {
        assert(log_.is_valid());
        assert(resource_ != nullptr);
    }

    bm::connect_params Connector::params() const noexcept { return params_; }

    Status Connector::status() const noexcept { return status_; }

    void Connector::close() {
        OTX_ZONE_N("mysql::Connector::close");
        log_->debug("Alias: {} close connection", alias_);
        if (status_ != Status::Connected) {
            return;
        }
        // The non-throwing overload: close() also runs from ~Connector(), and
        // the COM_QUIT it writes fails (broken_pipe) when the server has
        // already dropped the connection. The transport is closed either way,
        // so the connector is Closed whatever the quit's verdict.
        boost::system::error_code ec;
        bm::diagnostics diag;
        conn_.close(ec, diag);
        if (ec) {
            log_->warn("Alias: {} close failed: {}", alias_, ec.message());
        }
        status_ = Status::Closed;
    }

    Connector::~Connector() { close(); }

    core::error_t Connector::cancelled_error() const {
        return connection_error("[Run query] Connector with alias: " + alias_ + " was cancelled");
    }

    void Connector::cancel() noexcept {
        OTX_ZONE_N("mysql::Connector::cancel");
        cancel_->requested.store(true, std::memory_order_release);
        try {
            // The signal belongs to the strand: the emission is posted there, after the store above,
            // so a statement either sees `requested` before its next operation or is in one whose
            // slot the emission reaches.
            asio::post(strand_, [state = cancel_] { state->signal.emit(asio::cancellation_type::terminal); });
        } catch (...) {
            // Posting allocates; without the emission the statement still stops at its next check.
        }
    }

    asio::awaitable<core::error_t> Connector::asyncConnect_(bm::diagnostics& diag) {
        boost::system::error_code ec;
        if (cancel_->requested.load(std::memory_order_acquire)) {
            co_return cancelled_error();
        }
        // The deadline, and cancel() too: the connect binds the cancel signal's slot like a
        // statement (cancel_after forwards the slot of the handler it wraps), so a reconnect of a
        // server that never answers ends at the shutdown, not at its deadline.
        co_await conn_.async_connect(
            params_,
            diag,
            asio::cancel_after(
                connect_timeout_,
                asio::bind_cancellation_slot(cancel_->signal.slot(), asio::redirect_error(asio::use_awaitable, ec))));
        if (cancel_->requested.load(std::memory_order_acquire)) {
            co_return cancelled_error();
        }
        if (ec) {
            co_return connection_error(ec.message());
        }
        connection_id_.reset();
        co_return core::error_t::no_error();
    }

    asio::awaitable<core::error_t> Connector::asyncPing_(bm::diagnostics& diag) {
        boost::system::error_code ec;
        if (cancel_->requested.load(std::memory_order_acquire)) {
            co_return cancelled_error();
        }
        co_await conn_.async_ping(
            diag,
            asio::cancel_after(
                connect_timeout_,
                asio::bind_cancellation_slot(cancel_->signal.slot(), asio::redirect_error(asio::use_awaitable, ec))));
        if (cancel_->requested.load(std::memory_order_acquire)) {
            co_return cancelled_error();
        }
        if (ec) {
            co_return connection_error(ec.message());
        }
        co_return core::error_t::no_error();
    }

    void Connector::reset_connection_on_strand() noexcept {
        status_ = Status::Disconnected;
        connection_id_.reset();
        try {
            conn_ = bm::any_connection{strand_};
            conn_.set_meta_mode(bm::metadata_mode::full);
        } catch (...) {
        }
    }

    void Connector::cancel_on_server_best_effort() noexcept {
        if (!connection_id_.has_value()) {
            return;
        }
        const std::uint64_t id = *connection_id_;
        try {
            asio::io_context kill_io;
            bm::any_connection kill_conn{kill_io};
            auto kill_coro = [&]() -> asio::awaitable<void> {
                boost::system::error_code ec;
                bm::diagnostics diag;
                co_await kill_conn.async_connect(
                    params_,
                    diag,
                    asio::cancel_after(connect_timeout_, asio::redirect_error(asio::use_awaitable, ec)));
                if (ec) {
                    log_->warn("Alias: {} KILL QUERY {} connect failed: {}", alias_, id, ec.message());
                    co_return;
                }
                bm::results res;
                co_await kill_conn.async_execute(
                    "KILL QUERY " + std::to_string(id),
                    res,
                    diag,
                    asio::cancel_after(connect_timeout_, asio::redirect_error(asio::use_awaitable, ec)));
                if (ec) {
                    log_->warn("Alias: {} KILL QUERY {} failed: {}", alias_, id, ec.message());
                }
                co_await kill_conn.async_close(
                    diag,
                    asio::cancel_after(connect_timeout_, asio::redirect_error(asio::use_awaitable, ec)));
            };
            asio::co_spawn(kill_io, kill_coro(), asio::detached);
            kill_io.run();
        } catch (const std::exception& e) {
            log_->warn("Alias: {} KILL QUERY {} exception: {}", alias_, id, e.what());
        } catch (...) {
        }
    }

    core::error_t Connector::connectWithTimeout(bm::diagnostics& diag) {
        OTX_ZONE_N("mysql::Connector::connectWithTimeout");
        // strand_, never conn_.get_executor(): that executor is the stream's, and the connect replaces
        // the stream (variant_stream's connect assigns a fresh socket) on whichever thread runs the
        // spawned coroutine — on an io_context more than one thread runs, another thread, while this
        // one would still be reading it. strand_ is never written after the constructor.
        auto& io = strand_.get_inner_executor().context();
        auto outcome = otterstax::spawn_marshaled<otterstax::asio_error_t>(strand_, asyncConnect_(diag), resource_);
        // The calling thread runs the connection's io_context until the connect completed: the
        // backend agent that owns the connector (and its io_context) runs it on its own thread for
        // every statement, and nobody else does. An io_context other threads run as well (a test's
        // pool) is driven by them too; run_one_for only bounds this thread's wait for its next handler.
        while (outcome.wait_for(std::chrono::seconds(0)) != std::future_status::ready) {
            if (io.stopped()) {
                io.restart();
            }
            io.run_one_for(std::chrono::milliseconds(10));
        }
        return outcome.get();
    }

    core::error_t Connector::query_error(const boost::system::error_code& ec,
                                         const bm::diagnostics& diag,
                                         std::string_view query) const {
        std::string what = "[Run query] Alias: " + alias_ + " query [" + std::string(query) + "] failed: (" +
                           std::to_string(ec.value()) + ") " + ec.message();
        if (!diag.server_message().empty()) {
            what += ": " + to_std_string(diag.server_message());
        }
        log_->error(what);
        return core::error_t(classify_error(ec), std::pmr::string{what.c_str(), resource_});
    }

    core::error_t Connector::connection_error(std::string_view what) const {
        return core::error_t(core::error_code_t::io_error, std::pmr::string{what.data(), what.size(), resource_});
    }

    core::error_t Connector::connect() {
        OTX_ZONE_N("mysql::Connector::connect");
        conn_.set_meta_mode(bm::metadata_mode::full);
        boost::mysql::diagnostics diag;
        if (auto err = connectWithTimeout(diag); err.contains_error()) {
            log_->debug("Alias: {} connect failed: {}", alias_, err.what);
            return tryReconnect();
        }
        status_ = Status::Connected;
        return core::error_t::no_error();
    }

    bool Connector::isConnected() {
        OTX_ZONE_N("mysql::Connector::isConnected");
        if (status_ != Status::Connected)
            return false;
        boost::mysql::diagnostics diag;
        auto& io = strand_.get_inner_executor().context();
        auto outcome = otterstax::spawn_marshaled<otterstax::asio_error_t>(strand_, asyncPing_(diag), resource_);
        while (outcome.wait_for(std::chrono::seconds(0)) != std::future_status::ready) {
            if (io.stopped()) {
                io.restart();
            }
            io.run_one_for(std::chrono::milliseconds(10));
        }
        auto err = outcome.get();
        if (err.contains_error()) {
            reset_connection_on_strand();
            log_->debug("Alias: {} Ping failed: {}", alias_, err.what.c_str());
            return false;
        }
        return true;
    }

    core::error_t Connector::tryReconnect() {
        OTX_ZONE_N("mysql::Connector::tryReconnect");
        if (status_ == Status::Connected) {
            return core::error_t::no_error();
        }
        status_ = Status::Disconnected;
        size_t attempts = 0;
        log_->debug("Alias: {} Try to reconnect", alias_);

        std::string last_failure;
        boost::mysql::diagnostics diag;
        do {
            if (cancel_->requested.load(std::memory_order_acquire)) {
                return cancelled_error();
            }
            log_->debug("Alias: {} Attempt: {}", alias_, attempts);
            core::error_t err = connectWithTimeout(diag);
            if (!err.contains_error()) {
                log_->debug("Alias: {} Reconnect success", alias_);
                status_ = Status::Connected;
                return core::error_t::no_error();
            }
            last_failure.assign(err.what.data(), err.what.size());
            log_->debug("Alias: {} Reconnect attempt: {} failed: {} - {}",
                        alias_,
                        attempts,
                        last_failure,
                        diag.server_message());
            ++attempts;
            if (cancel_->requested.load(std::memory_order_acquire)) {
                return cancelled_error();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        } while (attempts < 3);
        std::string error = "[Connector] Alias: " + alias_ + " connect failed: " + last_failure;
        if (!diag.server_message().empty()) {
            error += ": " + to_std_string(diag.server_message());
        }
        log_->error(error);
        return connection_error(error);
    }

    bool Connector::isClosed() const noexcept { return status_ == Status::Closed; }
    std::string Connector::alias() const noexcept { return alias_; }

    asio::awaitable<core::error_t>
    Connector::streamQuery(std::string_view query, bool in_transaction, stream_callbacks_t callbacks) {
        auto outcome = co_await asio::co_spawn(strand_,
                                               streamOnStrand_(std::string{query}, in_transaction, callbacks),
                                               asio::use_awaitable);
        co_return std::move(*outcome);
    }

    asio::awaitable<std::optional<core::error_t>>
    Connector::streamOnStrand_(std::string query, bool in_transaction, stream_callbacks_t callbacks) {
        last_timed_out_ = false;
        if (status_ != Status::Connected) {
            std::string err = "[Stream query] Connector with alias: " + alias_ + " is not connected";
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
            std::string err = "[Stream query] Alias: " + alias_ + " statement timed out after " +
                              std::to_string(statement_timeout_.count()) + " ms";
            log_->error(err);
            return connection_error(err);
        };
        auto cancellable = [this](boost::system::error_code& ec) {
            return asio::bind_cancellation_slot(cancel_->signal.slot(),
                                                asio::redirect_error(asio::use_awaitable, ec));
        };
        auto check_op = [&](const boost::system::error_code& ec,
                            const bm::diagnostics& diag) -> std::optional<core::error_t> {
            if (cancel_->requested.load(std::memory_order_acquire)) {
                reset_connection_on_strand();
                return cancelled_error();
            }
            if (!ec) {
                return std::nullopt;
            }
            if (bounded && (ec == asio::error::operation_aborted || remaining().count() == 0)) {
                return handle_timeout();
            }
            auto err = query_error(ec, diag, query);
            if (err.type == core::error_code_t::io_error) {
                reset_connection_on_strand();
            }
            return err;
        };
        auto abort_for_force_reset = [&](core::error_t err) -> core::error_t {
            last_timed_out_ = true;
            cancel_on_server_best_effort();
            reset_connection_on_strand();
            return err;
        };

        if (cancel_->requested.load(std::memory_order_acquire)) {
            co_return cancelled_error();
        }
        log_->debug("Alias: {} stream query: {}", alias_, query);

        boost::system::error_code ec;
        bm::diagnostics diag;
        bm::statement statement;
        if (bounded) {
            const auto left = remaining();
            if (left.count() == 0) {
                co_return handle_timeout();
            }
            statement = co_await conn_.async_prepare_statement(query, diag, asio::cancel_after(left, cancellable(ec)));
        } else {
            statement = co_await conn_.async_prepare_statement(query, diag, cancellable(ec));
        }
        if (auto failed = check_op(ec, diag)) {
            co_return std::move(*failed);
        }

        bm::execution_state exec_state;
        // Close prepared statement on a complete Connected connection; otherwise reset so no statement leaks.
        auto close_or_reset_stmt = [&]() -> asio::awaitable<void> {
            if (status_ != Status::Connected) {
                co_return;
            }
            if (!exec_state.complete() || cancel_->requested.load(std::memory_order_acquire)) {
                reset_connection_on_strand();
                co_return;
            }
            boost::system::error_code close_ec;
            bm::diagnostics close_diag;
            if (bounded) {
                const auto left = remaining();
                if (left.count() == 0) {
                    reset_connection_on_strand();
                    co_return;
                }
                co_await conn_.async_close_statement(statement,
                                                     close_diag,
                                                     asio::cancel_after(left, cancellable(close_ec)));
            } else {
                co_await conn_.async_close_statement(statement, close_diag, cancellable(close_ec));
            }
            if (close_ec || cancel_->requested.load(std::memory_order_acquire)) {
                reset_connection_on_strand();
            }
        };

        if (bounded) {
            const auto left = remaining();
            if (left.count() == 0) {
                co_return handle_timeout();
            }
            co_await conn_.async_start_execution(statement.bind(),
                                                 exec_state,
                                                 diag,
                                                 asio::cancel_after(left, cancellable(ec)));
        } else {
            co_await conn_.async_start_execution(statement.bind(), exec_state, diag, cancellable(ec));
        }
        if (auto failed = check_op(ec, diag)) {
            co_await close_or_reset_stmt();
            co_return std::move(*failed);
        }

        bool draining = false;
        core::error_t handler_err = core::error_t::no_error();

        auto meta_verdict = callbacks.on_meta(exec_state.meta());
        if (meta_verdict.force_reset) {
            co_return abort_for_force_reset(std::move(meta_verdict.error));
        }
        if (meta_verdict.error.contains_error()) {
            handler_err = std::move(meta_verdict.error);
            if (!in_transaction) {
                co_await close_or_reset_stmt();
                co_return handler_err;
            }
            draining = true;
        } else if (callbacks.is_cancelled()) {
            if (!in_transaction) {
                reset_connection_on_strand();
                co_return core::error_t::no_error();
            }
            draining = true;
        }

        while (exec_state.should_read_rows()) {
            if (cancel_->requested.load(std::memory_order_acquire)) {
                reset_connection_on_strand();
                co_return cancelled_error();
            }
            if (!draining && callbacks.is_cancelled()) {
                if (!in_transaction) {
                    reset_connection_on_strand();
                    co_return core::error_t::no_error();
                }
                draining = true;
            }
            bm::rows_view batch;
            if (bounded) {
                const auto left = remaining();
                if (left.count() == 0) {
                    co_return handle_timeout();
                }
                batch =
                    co_await conn_.async_read_some_rows(exec_state, diag, asio::cancel_after(left, cancellable(ec)));
            } else {
                batch = co_await conn_.async_read_some_rows(exec_state, diag, cancellable(ec));
            }
            if (auto failed = check_op(ec, diag)) {
                co_await close_or_reset_stmt();
                co_return std::move(*failed);
            }
            if (!draining && !batch.empty()) {
                auto row_verdict = callbacks.on_rows(batch);
                if (row_verdict.force_reset) {
                    co_return abort_for_force_reset(std::move(row_verdict.error));
                }
                if (callbacks.is_cancelled()) {
                    if (!in_transaction) {
                        reset_connection_on_strand();
                        co_return core::error_t::no_error();
                    }
                    draining = true;
                } else if (row_verdict.error.contains_error()) {
                    handler_err = std::move(row_verdict.error);
                    if (!in_transaction) {
                        reset_connection_on_strand();
                        co_return handler_err;
                    }
                    draining = true;
                }
            }
        }

        if (!in_transaction && !exec_state.complete() && callbacks.is_cancelled()) {
            reset_connection_on_strand();
            co_return core::error_t::no_error();
        }
        // Drain any remaining resultsets so the connection remains usable for the next statement.
        while (exec_state.should_read_head()) {
            if (bounded) {
                const auto left = remaining();
                if (left.count() == 0) {
                    co_return handle_timeout();
                }
                co_await conn_.async_read_resultset_head(exec_state, diag, asio::cancel_after(left, cancellable(ec)));
            } else {
                co_await conn_.async_read_resultset_head(exec_state, diag, cancellable(ec));
            }
            if (auto failed = check_op(ec, diag)) {
                co_await close_or_reset_stmt();
                co_return std::move(*failed);
            }
            while (exec_state.should_read_rows()) {
                if (bounded) {
                    const auto left = remaining();
                    if (left.count() == 0) {
                        co_return handle_timeout();
                    }
                    std::ignore = co_await conn_.async_read_some_rows(exec_state,
                                                                      diag,
                                                                      asio::cancel_after(left, cancellable(ec)));
                } else {
                    std::ignore = co_await conn_.async_read_some_rows(exec_state, diag, cancellable(ec));
                }
                if (auto failed = check_op(ec, diag)) {
                    co_await close_or_reset_stmt();
                    co_return std::move(*failed);
                }
            }
        }

        if (bounded) {
            const auto left = remaining();
            if (left.count() == 0) {
                if (handler_err.contains_error()) {
                    reset_connection_on_strand();
                    co_return handler_err;
                }
                co_return handle_timeout();
            }
            co_await conn_.async_close_statement(statement, diag, asio::cancel_after(left, cancellable(ec)));
        } else {
            co_await conn_.async_close_statement(statement, diag, cancellable(ec));
        }
        if (auto failed = check_op(ec, diag)) {
            if (status_ == Status::Connected) {
                reset_connection_on_strand();
            }
            if (handler_err.contains_error()) {
                co_return handler_err;
            }
            co_return std::move(*failed);
        }
        co_return handler_err;
    }

    std::unique_ptr<IConnector> make_mysql_connector(std::pmr::memory_resource* resource,
                                                     asio::io_context& io_ctx,
                                                     bm::connect_params params,
                                                     std::string alias) {
        return std::make_unique<Connector>(resource, io_ctx, std::move(params), std::move(alias));
    }
} // namespace mysql
