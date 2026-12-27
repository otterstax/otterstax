// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/scheduled_session_base.hpp"

#include "backends/common/backend_actor.hpp"
#include "utility/logger.hpp"
#include "utility/tracy_profiler.hpp"

#include <algorithm>
#include <iterator>

namespace otterstax::backends {
    std::optional<std::string> format_transaction_statement(transaction_step_t step,
                                                            std::string_view savepoint,
                                                            std::string_view begin_sql,
                                                            char quote) {
        if (step == transaction_step_t::unpin) {
            return std::string{};
        }
        const bool names_savepoint = step == transaction_step_t::savepoint ||
                                     step == transaction_step_t::rollback_to_savepoint ||
                                     step == transaction_step_t::release_savepoint;
        if (names_savepoint && savepoint.empty()) {
            return std::nullopt;
        }
        std::string quoted;
        if (names_savepoint) {
            quoted.reserve(savepoint.size() + 2);
            quoted.push_back(quote);
            for (char ch : savepoint) {
                if (ch == quote) {
                    quoted.push_back(quote);
                }
                quoted.push_back(ch);
            }
            quoted.push_back(quote);
        }
        switch (step) {
            case transaction_step_t::begin:
                return std::string{begin_sql};
            case transaction_step_t::commit:
                return std::string{"COMMIT"};
            case transaction_step_t::rollback:
                return std::string{"ROLLBACK"};
            case transaction_step_t::savepoint:
                return "SAVEPOINT " + quoted;
            case transaction_step_t::rollback_to_savepoint:
                return "ROLLBACK TO SAVEPOINT " + quoted;
            case transaction_step_t::release_savepoint:
                return "RELEASE SAVEPOINT " + quoted;
            case transaction_step_t::unpin:
                break;
        }
        return std::nullopt;
    }

    scheduled_session_base_t::scheduled_session_base_t(std::pmr::memory_resource* resource,
                                                       std::string log_label,
                                                       const components::casts::cast_registry_t* casts)
        : resource_(resource)
        , log_label_(std::move(log_label))
        , log_(get_logger(logger_tag::BACKENDS))
        , casts_(casts) {}

    scheduled_session_base_t::~scheduled_session_base_t() = default;

    core::error_t scheduled_session_base_t::connect() {
        OTX_ZONE_N("scheduled_session::connect");
        if (!do_has_connector()) {
            return error(core::error_code_t::internal_error, "no connector attached");
        }
        connecting_.store(true, std::memory_order_release);
        auto failed = do_connect();
        if (failed.contains_error()) {
            connecting_.store(false, std::memory_order_release);
            open_.store(false, std::memory_order_release);
            return failed;
        }
        reopen_ = false;
        auto checked = do_check_session();
        connecting_.store(false, std::memory_order_release);
        if (!checked.contains_error()) {
            mark_used();
            open_.store(true, std::memory_order_release);
        } else {
            open_.store(false, std::memory_order_release);
        }
        return checked;
    }

    void scheduled_session_base_t::close_idle() noexcept {
        OTX_ZONE_N("scheduled_session::close_idle");
        open_.store(false, std::memory_order_release);
        last_used_at_.reset();
        reopen_ = true;
        if (do_has_connector()) {
            try {
                do_close();
            } catch (...) {
            }
        }
    }

    void scheduled_session_base_t::mark_lazy() noexcept {
        reopen_ = true;
        open_.store(false, std::memory_order_release);
    }

    void scheduled_session_base_t::cancel() noexcept {
        OTX_ZONE_N("scheduled_session::cancel");
        cancelled_.store(true, std::memory_order_release);
        open_.store(false, std::memory_order_release);
        if (do_has_connector()) {
            do_cancel();
        }
    }

    core::error_t scheduled_session_base_t::error(core::error_code_t code, std::string_view what) const {
        return core::error_t{code, std::pmr::string{what.data(), what.size(), resource_}};
    }

    core::error_t scheduled_session_base_t::ready() {
        if (cancelled_.load(std::memory_order_acquire)) {
            return error(core::error_code_t::io_error, "the server is shutting down");
        }
        if (!do_has_connector()) {
            return error(core::error_code_t::internal_error, "no connector attached");
        }
        if (do_is_closed() && !reopen_) {
            return error(core::error_code_t::io_error, "the connection is closed");
        }
        if (reopen_) {
            return reconnect();
        }
        const auto now = std::chrono::steady_clock::now();
        const bool needs_check = !last_used_at_.has_value() || check_after_idle_.count() == 0 ||
                                 (now - *last_used_at_) >= check_after_idle_;
        if (needs_check) {
            if (!do_is_connected()) {
                last_used_at_.reset();
                return reconnect();
            }
            last_used_at_ = now;
        }
        return core::error_t::no_error();
    }

    core::error_t scheduled_session_base_t::reconnect() {
        OTX_ZONE_N("scheduled_session::reconnect");
        if (!do_has_connector()) {
            return error(core::error_code_t::internal_error, "no connector attached");
        }
        if (reachability_ != nullptr && reachability_->is_unreachable()) {
            const auto secs = std::chrono::duration_cast<std::chrono::seconds>(reachability_->interval()).count();
            return error(core::error_code_t::io_error,
                         "the backend is unreachable: a connect failed less than " + std::to_string(secs) +
                             " s ago, the next one is tried after that");
        }
        connecting_.store(true, std::memory_order_release);
        auto failed = do_try_reconnect();
        if (failed.contains_error()) {
            if (reachability_ != nullptr) {
                reachability_->mark_unreachable();
            }
            connecting_.store(false, std::memory_order_release);
            open_.store(false, std::memory_order_release);
            return error(core::error_code_t::io_error,
                         "the backend is unreachable: " + std::string{failed.what.data(), failed.what.size()});
        }
        if (reachability_ != nullptr) {
            reachability_->mark_reachable();
        }
        reopen_ = false;
        auto checked = do_check_session();
        connecting_.store(false, std::memory_order_release);
        if (!checked.contains_error()) {
            mark_used();
            open_.store(true, std::memory_order_release);
        } else {
            open_.store(false, std::memory_order_release);
        }
        return checked;
    }

    bool scheduled_session_base_t::can_retry_stale(const core::error_t& failed) const noexcept {
        if (do_in_transaction() || cancelled_.load(std::memory_order_acquire) || !do_has_connector()) {
            return false;
        }
        if (failed.type != core::error_code_t::io_error && failed.type != core::error_code_t::connection_closed) {
            return false;
        }
        return !do_last_error_timed_out();
    }

    std::chrono::steady_clock::time_point scheduled_session_base_t::stream_deadline() const noexcept {
        const auto timeout = do_statement_timeout();
        return timeout.count() > 0 ? std::chrono::steady_clock::now() + timeout
                                   : std::chrono::steady_clock::time_point::max();
    }

    void scheduled_session_base_t::reset_session() {
        OTX_ZONE_N("scheduled_session::reset_session");
        if (log_.is_valid()) {
            log_->warn("{}: a transaction ended in an unknown state: the session is replaced", log_label_);
        }
        if (!do_has_connector()) {
            return;
        }
        do_close();
        if (cancelled_.load(std::memory_order_acquire)) {
            return;
        }
        if (auto failed = reconnect(); failed.contains_error() && log_.is_valid()) {
            log_->error("{}: reconnect failed: {}", log_label_, failed.what.c_str());
        }
    }

    void scheduled_session_base_t::mark_used() noexcept {
        last_used_at_ = std::chrono::steady_clock::now();
    }

    void scheduled_session_base_t::mark_reopen() noexcept {
        reopen_ = true;
        open_.store(false, std::memory_order_release);
        last_used_at_.reset();
    }

    void scheduled_session_base_t::wake_actor(backend_actor_t* waker) noexcept {
        if (waker != nullptr) {
            waker->wake();
        }
    }

    core::error_t scheduled_session_base_t::do_execute(std::string_view) {
        return error(core::error_code_t::unimplemented_yet,
                     std::string{do_dialect_name()} + " has no transactions");
    }

    core::error_t scheduled_session_base_t::do_step(transaction_step_t step, std::string) {
        if (step == transaction_step_t::unpin) {
            return core::error_t::no_error();
        }
        return error(core::error_code_t::unimplemented_yet,
                     std::string{do_dialect_name()} +
                         " has no transactions: a write inside a transaction block is not supported");
    }

    rows_answer_t scheduled_session_base_t::execute_read(
        const std::string& sql,
        const std::vector<std::optional<std::string>>& declared,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t metadata) {
        if (!do_in_transaction()) {
            if (auto refused = ready(); refused.contains_error()) {
                return refused;
            }
        }
        if (do_is_broken()) {
            return do_broken_error("a read");
        }
        if (log_.is_valid()) {
            log_->debug("{} read: \"{}\"", log_label_, sql);
        }
        auto rows = do_read(sql, declared, target_types, timezone, as_answered, metadata);
        if (rows.has_error() && can_retry_stale(rows.error())) {
            if (log_.is_valid()) {
                log_->debug("{} read failed on stale connection, retrying once: {}",
                            log_label_,
                            rows.error().what.c_str());
            }
            last_used_at_.reset();
            if (auto reconnected = reconnect(); !reconnected.contains_error()) {
                rows = do_read(sql, declared, target_types, timezone, as_answered, metadata);
            } else {
                rows = reconnected;
            }
        }
        if (rows.has_error()) {
            do_note_failure(rows.error());
            return rows.error();
        }
        mark_used();
        return rows;
    }

    void scheduled_session_base_t::execute_stream_read(
        const std::string& sql,
        const std::vector<std::optional<std::string>>& declared,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t metadata,
        stream_window_t* window) {
        stream_producer_guard_t guard(window);
        if (window == nullptr || window->is_cancelled()) {
            return;
        }
        if (!do_in_transaction()) {
            if (auto refused = ready(); refused.contains_error()) {
                window->finish_error(std::move(refused));
                return;
            }
        }
        if (do_is_broken()) {
            window->finish_error(do_broken_error("a read"));
            return;
        }
        if (casts_ == nullptr) {
            window->finish_error(error(core::error_code_t::internal_error,
                                       std::string{do_dialect_name()} + " session has no cast registry"));
            return;
        }
        if (log_.is_valid()) {
            log_->debug("{} stream_read: \"{}\"", log_label_, sql);
        }
        auto res =
            do_stream_once(sql, declared, target_types, timezone, as_answered, metadata, window, stream_deadline());
        if (res.error.contains_error() && !res.pushed_any && !res.aborted && !window->is_cancelled() &&
            can_retry_stale(res.error)) {
            if (log_.is_valid()) {
                log_->debug("{} stream_read failed on stale connection, retrying once: {}",
                            log_label_,
                            res.error.what.c_str());
            }
            last_used_at_.reset();
            if (auto reconnected = reconnect(); !reconnected.contains_error()) {
                res = do_stream_once(sql,
                                     declared,
                                     target_types,
                                     timezone,
                                     as_answered,
                                     metadata,
                                     window,
                                     stream_deadline());
            } else {
                res = stream_run_result_t{std::move(reconnected), false, false, false, false};
            }
        }
        const bool transport_ok = !res.connection_dropped && do_is_transport_connected();
        if (!transport_ok) {
            mark_reopen();
        }
        if (res.finished_error) {
            return;
        }
        if (res.error.contains_error()) {
            do_note_failure(res.error);
            if (!window->is_cancelled()) {
                window->finish_error(std::move(res.error));
            }
            return;
        }
        if (transport_ok && (do_update_last_used_on_stream_cancel() || (!res.aborted && !window->is_cancelled()))) {
            mark_used();
        }
        if (!res.aborted && !window->is_cancelled()) {
            window->finish_eof();
        }
    }

    core::result_wrapper_t<write_answer_t>
    scheduled_session_base_t::execute_write(const std::string& sql,
                                            write_kind_t kind,
                                            bool strict_store,
                                            const qualified_name_t& table) {
        if (!do_in_transaction()) {
            if (auto refused = ready(); refused.contains_error()) {
                return refused;
            }
        }
        if (do_is_broken()) {
            return do_broken_error("a write");
        }
        if (auto refused = do_check_write(strict_store); refused.contains_error()) {
            return refused;
        }
        if (log_.is_valid()) {
            log_->debug("{} write: \"{}\"", log_label_, sql);
        }
        auto written = do_write(sql, kind, table);
        if (written.has_error()) {
            do_note_failure(written.error());
            return written.error();
        }
        mark_used();
        return written;
    }

    core::error_t scheduled_session_base_t::run_sql_transaction_step(sql_transaction_t& txn,
                                                                     transaction_step_t step,
                                                                     std::string savepoint,
                                                                     std::string_view begin_sql,
                                                                     char quote,
                                                                     bool rollback_to_savepoint_when_broken) {
        auto statement = format_transaction_statement(step, savepoint, begin_sql, quote);
        if (!statement) {
            return error(core::error_code_t::invalid_parameter, "a savepoint step without a savepoint name");
        }
        if (step == transaction_step_t::unpin) {
            if (!txn.in_transaction) {
                return core::error_t::no_error();
            }
            txn.clear();
            if (do_execute("ROLLBACK").contains_error()) {
                reset_session();
            }
            return error(core::error_code_t::invalid_parameter,
                         "a transaction was unpinned after a transaction statement ran on it: it was rolled back");
        }
        if (step == transaction_step_t::commit && txn.is_broken()) {
            auto refused = do_broken_error("COMMIT");
            txn.clear();
            if (do_execute("ROLLBACK").contains_error()) {
                reset_session();
            }
            return refused;
        }
        if (step == transaction_step_t::commit || step == transaction_step_t::rollback) {
            txn.clear();
            auto failed = step == transaction_step_t::commit ? do_commit() : do_execute(*statement);
            if (failed.contains_error()) {
                reset_session();
            } else {
                mark_used();
            }
            return failed;
        }
        if (txn.is_broken() && !(rollback_to_savepoint_when_broken && step == transaction_step_t::rollback_to_savepoint)) {
            return do_broken_error(*statement);
        }
        if (!txn.in_transaction) {
            if (auto refused = ready(); refused.contains_error()) {
                return refused;
            }
        }
        if (step == transaction_step_t::begin) {
            txn.clear();
        }
        txn.in_transaction = true;
        if (auto failed = do_execute(*statement); failed.contains_error()) {
            do_note_failure(failed);
            return failed;
        }
        auto held = std::find(txn.savepoints.begin(), txn.savepoints.end(), savepoint);
        switch (step) {
            case transaction_step_t::savepoint:
                txn.savepoints.push_back(std::move(savepoint));
                break;
            case transaction_step_t::rollback_to_savepoint:
                if (held != txn.savepoints.end()) {
                    const auto position = static_cast<std::size_t>(held - txn.savepoints.begin());
                    txn.savepoints.erase(std::next(held), txn.savepoints.end());
                    if (rollback_to_savepoint_when_broken && txn.broken_savepoints &&
                        position < *txn.broken_savepoints) {
                        txn.broken_savepoints.reset();
                        txn.broken_what.clear();
                    }
                }
                break;
            case transaction_step_t::release_savepoint:
                txn.savepoints.erase(held, txn.savepoints.end());
                break;
            default:
                break;
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<federation::discovered_tables_t>
    scheduled_session_base_t::discover_now(const qualified_name_t& scope) {
        OTX_ZONE_N("scheduled_session::discover_now");
        if (!do_in_transaction()) {
            if (auto refused = ready(); refused.contains_error()) {
                return refused;
            }
        }
        auto reply = do_discover(scope);
        if (reply.has_error() && can_retry_stale(reply.error())) {
            if (log_.is_valid()) {
                log_->debug("{} discover failed on stale connection, retrying once: {}",
                            log_label_,
                            reply.error().what.c_str());
            }
            last_used_at_.reset();
            if (auto reconnected = reconnect(); !reconnected.contains_error()) {
                reply = do_discover(scope);
            } else {
                reply = reconnected;
            }
        }
        if (!reply.has_error()) {
            mark_used();
        }
        return reply;
    }
} // namespace otterstax::backends
