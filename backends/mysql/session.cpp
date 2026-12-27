// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/mysql/session.hpp"

#include "backends/common/cast_fallback.hpp"
#include "backends/mysql/chunk_converter.hpp"
#include "catalog/discovery.hpp"
#include "utility/tracy_profiler.hpp"

#include <charconv>
#include <exception>
#include <utility>

namespace otterstax::backends::mysql {
    namespace {
        template<typename OnMeta, typename OnRows, typename IsCancelled>
        ::boost::asio::awaitable<core::error_t> run_stream_with_owned_callbacks(::mysql::IConnector& connector,
                                                                                std::string_view query,
                                                                                bool in_transaction,
                                                                                OnMeta on_meta,
                                                                                OnRows on_rows,
                                                                                IsCancelled is_cancelled) {
            ::mysql::stream_callbacks_t callbacks{
                otterstax::function_ref_t<::mysql::stream_verdict_t(::boost::mysql::metadata_collection_view)>{on_meta},
                otterstax::function_ref_t<::mysql::stream_verdict_t(::boost::mysql::rows_view)>{on_rows},
                otterstax::function_ref_t<bool()>{is_cancelled}};
            co_return co_await connector.streamQuery(query, in_transaction, callbacks);
        }
    } // namespace

    std::optional<std::uint64_t> mysql_update_rows_matched(std::string_view info) {
        OTX_ZONE_N("mysql::update_rows_matched");
        std::uint64_t numbers[3] = {0, 0, 0};
        std::size_t count = 0;
        const char* at = info.data();
        const char* last = info.data() + info.size();
        while (at != last) {
            if (*at < '0' || *at > '9') {
                ++at;
                continue;
            }
            std::uint64_t value = 0;
            auto [end, ec] = std::from_chars(at, last, value);
            if (ec != std::errc{} || count == 3) {
                return std::nullopt;
            }
            numbers[count++] = value;
            at = end;
        }
        if (count != 3) {
            return std::nullopt;
        }
        return numbers[0];
    }

    mysql_session_t::mysql_session_t(std::pmr::memory_resource* resource,
                                     std::string log_label,
                                     const components::casts::cast_registry_t* casts)
        : scheduled_actor_session_t<mysql_session_t>(resource, std::move(log_label), casts) {}

    mysql_session_t::~mysql_session_t() = default;

    void mysql_session_t::attach(std::unique_ptr<::mysql::IConnector> connector) {
        connector_ = std::move(connector);
    }

    actor_zeta::unique_future<void> mysql_session_t::dispatch_extra(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<mysql_session_t, &mysql_session_t::read>:
                co_await actor_zeta::dispatch(this, &mysql_session_t::read, msg);
                break;
            case actor_zeta::msg_id<mysql_session_t, &mysql_session_t::stream_read>:
                co_await actor_zeta::dispatch(this, &mysql_session_t::stream_read, msg);
                break;
            case actor_zeta::msg_id<mysql_session_t, &mysql_session_t::write>:
                co_await actor_zeta::dispatch(this, &mysql_session_t::write, msg);
                break;
            case actor_zeta::msg_id<mysql_session_t, &mysql_session_t::step>:
                co_await actor_zeta::dispatch(this, &mysql_session_t::step, msg);
                break;
            case actor_zeta::msg_id<mysql_session_t, &mysql_session_t::discover>:
                co_await actor_zeta::dispatch(this, &mysql_session_t::discover, msg);
                break;
            default:
                break;
        }
        co_return;
    }

    core::error_t mysql_session_t::do_execute(std::string_view sql) {
        if (log_.is_valid()) {
            log_->debug("{}: \"{}\"", log_label_, sql);
        }
        auto ok = [](const ::boost::mysql::results&) -> otterstax::asio_error_t { return otterstax::asio_error_t{}; };
        return run<otterstax::asio_error_t>(sql, ok);
    }

    core::error_t mysql_session_t::do_check_session() {
        OTX_ZONE_N("mysql_session::check_session");
        session_refused_ = false;
        // Set UTC before reading sql_mode so TIMESTAMP values arrive as UTC fields without time-zone tables.
        auto zoned = run<otterstax::asio_error_t>(
            "SET SESSION time_zone = '+00:00'",
            [](const ::boost::mysql::results&) { return otterstax::asio_error_t{}; });
        if (zoned.contains_error()) {
            connector_->close();
            reopen_ = true;
            return error(zoned.type,
                         "the session's time_zone could not be set: " +
                             std::string{zoned.what.data(), zoned.what.size()});
        }
        bool no_backslash_escapes = false;
        strict_session_ = false;
        auto mode_handler =
            [this, &no_backslash_escapes](const ::boost::mysql::results& result) -> otterstax::asio_error_t {
            for (auto row : result.rows()) {
                if (row.size() != 0 && row.at(0).is_string()) {
                    const auto mode = row.at(0).as_string();
                    no_backslash_escapes = mode.find("NO_BACKSLASH_ESCAPES") != std::string_view::npos;
                    strict_session_ = mode.find("STRICT_TRANS_TABLES") != std::string_view::npos ||
                                      mode.find("STRICT_ALL_TABLES") != std::string_view::npos;
                }
                if (row.size() >= 2) {
                    if (row.at(1).is_uint64()) {
                        connector_->set_connection_id(row.at(1).as_uint64());
                    } else if (row.at(1).is_int64() && row.at(1).as_int64() >= 0) {
                        connector_->set_connection_id(static_cast<std::uint64_t>(row.at(1).as_int64()));
                    }
                }
            }
            return otterstax::asio_error_t{};
        };
        auto failed = run<otterstax::asio_error_t>("SELECT @@SESSION.sql_mode, CONNECTION_ID()", mode_handler);
        if (!failed.contains_error() && !no_backslash_escapes) {
            return core::error_t::no_error();
        }
        connector_->close();
        reopen_ = true;
        if (failed.contains_error()) {
            return error(failed.type,
                         "the session's sql_mode could not be read: " +
                             std::string{failed.what.data(), failed.what.size()});
        }
        session_refused_ = true;
        auto refused = error(core::error_code_t::unimplemented_yet,
                             "the server runs with sql_mode NO_BACKSLASH_ESCAPES: OtterStax escapes a backslash in "
                             "the string literals it sends");
        if (log_.is_valid()) {
            log_->error("{}", refused.what.c_str());
        }
        return refused;
    }

    void mysql_session_t::do_note_failure(const core::error_t& failed) {
        if (!txn_.in_transaction || txn_.is_broken() || !failed.contains_error()) {
            return;
        }
        if (failed.type == core::error_code_t::write_conflict) {
            txn_.broken_savepoints = 0;
            txn_.broken_code = failed.type;
            txn_.broken_what.assign(failed.what.data(), failed.what.size());
            txn_.savepoints.clear();
            // Roll back lock-wait timeouts without innodb_rollback_on_timeout so later statements stay out of txn.
            if (do_execute("ROLLBACK").contains_error()) {
                reset_session();
            }
        } else if (failed.type == core::error_code_t::io_error) {
            txn_.broken_savepoints = 0;
            txn_.broken_code = failed.type;
            txn_.broken_what.assign(failed.what.data(), failed.what.size());
            txn_.savepoints.clear();
        }
    }

    core::error_t mysql_session_t::do_broken_error(std::string_view what) const {
        return error(core::error_code_t::transaction_finalized,
                     std::string{what} + " refused: a statement of the backend transaction failed (" +
                         txn_.broken_what + "); only its ROLLBACK runs");
    }

    core::error_t mysql_session_t::do_check_write(bool strict_store) const {
        if (strict_store && !strict_session_) {
            return error(core::error_code_t::unimplemented_yet,
                         "the UPDATE narrows a value to its column's type, which MySQL range-checks only under a "
                         "strict sql_mode (STRICT_TRANS_TABLES or STRICT_ALL_TABLES); the session's sql_mode is "
                         "not strict");
        }
        return core::error_t::no_error();
    }

    core::error_t mysql_session_t::do_step(transaction_step_t step, std::string savepoint) {
        return run_sql_transaction_step(txn_, step, std::move(savepoint), "START TRANSACTION", '`', false);
    }

    mysql_session_t::unique_future<mysql_session_t::rows_t>
    mysql_session_t::read(std::string sql,
                          std::vector<components::types::complex_logical_type> target_types,
                          core::date::time_zone_t timezone,
                          bool as_answered,
                          backend_actor_t* waker) {
        OTX_ZONE_N("mysql_session::read");
        set_waker(waker);
        co_return execute_read(sql, {}, target_types, timezone, as_answered, 0);
    }

    mysql_session_t::unique_future<void>
    mysql_session_t::stream_read(std::string sql,
                                 std::vector<components::types::complex_logical_type> target_types,
                                 core::date::time_zone_t timezone,
                                 bool as_answered,
                                 stream_window_t* window,
                                 backend_actor_t* waker) {
        OTX_ZONE_N("mysql_session::stream_read");
        set_waker(waker);
        execute_stream_read(sql, {}, target_types, timezone, as_answered, 0, window);
        co_return;
    }

    mysql_session_t::unique_future<core::result_wrapper_t<write_answer_t>>
    mysql_session_t::write(std::string sql, write_kind_t kind, bool strict_store, backend_actor_t* waker) {
        OTX_ZONE_N("mysql_session::write");
        set_waker(waker);
        co_return execute_write(sql, kind, strict_store, {});
    }

    mysql_session_t::unique_future<core::error_t>
    mysql_session_t::step(transaction_step_t step, std::string savepoint, backend_actor_t* waker) {
        OTX_ZONE_N("mysql_session::step");
        set_waker(waker);
        co_return do_step(step, std::move(savepoint));
    }

    mysql_session_t::unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
    mysql_session_t::discover(qualified_name_t scope, backend_actor_t* waker) {
        OTX_ZONE_N("mysql_session::discover");
        set_waker(waker);
        co_return discover_now(scope);
    }

    rows_answer_t mysql_session_t::do_read(
        const std::string& sql,
        const std::vector<std::optional<std::string>>&,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t) {
        if (casts_ == nullptr) {
            return error(core::error_code_t::internal_error, "MySQL session has no cast registry");
        }
        bool handler_called = false;
        rows_t converted{std::vector<components::vector::data_chunk_t>{}};
        // Use the data-query overload so mock connectors route reads separately from discovery.
        auto handler = [this, &sql, &target_types, timezone, as_answered, &handler_called, &converted](
                           const ::boost::mysql::results& result) -> std::unique_ptr<components::vector::data_chunk_t> {
            handler_called = true;
            converted = convert_results_to_pages(resource_, *casts_, sql, result, target_types, timezone, as_answered);
            return nullptr;
        };
        auto outcome = run<std::unique_ptr<components::vector::data_chunk_t>>(sql, std::move(handler));
        if (outcome.has_error()) {
            return core::error_on(resource_, outcome.error());
        }
        if (handler_called) {
            return converted;
        }
        if (outcome.value()) {
            return adapt_preloaded_chunk(resource_,
                                         *casts_,
                                         sql,
                                         target_types,
                                         timezone,
                                         as_answered,
                                         std::move(*outcome.value()));
        }
        return error(core::error_code_t::internal_error, "the backend returned no result chunk");
    }

    scheduled_session_base_t::stream_run_result_t mysql_session_t::do_stream_once(
        const std::string& sql,
        const std::vector<std::optional<std::string>>&,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t,
        stream_window_t* window,
        std::chrono::steady_clock::time_point deadline) {
        bool emitted_any = false;
        const auto timeout = connector_->statement_timeout();
        auto timeout_error = [this, timeout] {
            return error(core::error_code_t::io_error,
                         "stream window push timed out after " + std::to_string(timeout.count()) + " ms");
        };
        if (!connector_->supports_stream()) {
            auto rows = do_read(sql, {}, target_types, timezone, as_answered, 0);
            if (rows.has_error()) {
                return stream_run_result_t{core::error_on(resource_, rows.error()), false, emitted_any, false, false};
            }
            for (auto& page : rows.value()) {
                if (window->is_cancelled()) {
                    return stream_run_result_t{core::error_t::no_error(), true, emitted_any, false, false};
                }
                const auto status = window->push(std::move(page), deadline);
                if (status == push_status_t::ok) {
                    emitted_any = true;
                    continue;
                }
                if (status == push_status_t::cancelled) {
                    return stream_run_result_t{core::error_t::no_error(), true, emitted_any, false, false};
                }
                return stream_run_result_t{timeout_error(), true, emitted_any, false, false};
            }
            return stream_run_result_t{core::error_t::no_error(), false, emitted_any, false, false};
        }

        mysql_stream_converter_t converter(resource_, *casts_, sql, target_types, timezone, as_answered);
        bool push_timed_out = false;
        auto on_meta = [this, &converter, &emitted_any](
                           ::boost::mysql::metadata_collection_view meta) -> ::mysql::stream_verdict_t {
            auto err = converter.init(meta);
            if (err.contains_error()) {
                return ::mysql::stream_verdict_t{core::error_on(resource_, err), false};
            }
            emitted_any = true;
            return ::mysql::stream_verdict_t{core::error_t::no_error(), false};
        };
        auto on_rows = [this, &converter, window, deadline, &emitted_any, &push_timed_out, &timeout_error](
                           const ::boost::mysql::rows_view& rows) -> ::mysql::stream_verdict_t {
            auto sink = [&](components::vector::data_chunk_t page) -> bool {
                const auto status = window->push(std::move(page), deadline);
                if (status == push_status_t::ok) {
                    emitted_any = true;
                    return true;
                }
                if (status == push_status_t::timed_out) {
                    push_timed_out = true;
                }
                return false;
            };
            auto err = converter.append_rows(
                rows,
                otterstax::function_ref_t<bool(components::vector::data_chunk_t)>{sink});
            if (err.contains_error()) {
                return ::mysql::stream_verdict_t{core::error_on(resource_, err), false};
            }
            if (push_timed_out) {
                return ::mysql::stream_verdict_t{timeout_error(), true};
            }
            return ::mysql::stream_verdict_t{core::error_t::no_error(), false};
        };
        auto is_cancelled = [window]() -> bool { return window->is_cancelled(); };

        try {
            auto outcome = otterstax::spawn_marshaled<otterstax::asio_error_t>(
                io_,
                run_stream_with_owned_callbacks(*connector_,
                                                sql,
                                                txn_.in_transaction,
                                                std::move(on_meta),
                                                std::move(on_rows),
                                                std::move(is_cancelled)),
                resource_);
            io_.restart();
            io_.run();
            auto err = outcome.get();
            if (err.contains_error()) {
                return stream_run_result_t{core::error_on(resource_, err), false, emitted_any, false, false};
            }
        } catch (const std::exception& e) {
            return stream_run_result_t{
                error(core::error_code_t::io_error, std::string{"the stream statement failed: "} + e.what()),
                false,
                emitted_any,
                false,
                false};
        }
        if (window->is_cancelled()) {
            return stream_run_result_t{core::error_t::no_error(), true, emitted_any, false, false};
        }
        if (auto tail = converter.flush()) {
            const auto status = window->push(std::move(*tail), deadline);
            if (status == push_status_t::timed_out) {
                return stream_run_result_t{timeout_error(), true, emitted_any, false, false};
            }
            if (status == push_status_t::ok) {
                emitted_any = true;
            }
        }
        return stream_run_result_t{core::error_t::no_error(), false, emitted_any, false, false};
    }

    core::result_wrapper_t<write_answer_t>
    mysql_session_t::do_write(const std::string& sql, write_kind_t kind, const qualified_name_t&) {
        const bool update = kind == write_kind_t::update;
        const bool insert = kind == write_kind_t::insert;
        bool info_missing = false;
        std::uint64_t generated_id = 0;
        auto handler = [update, insert, &info_missing, &generated_id](const ::boost::mysql::results& result) -> int64_t {
            if (insert) {
                generated_id = result.last_insert_id();
            }
            if (!update) {
                return static_cast<int64_t>(result.affected_rows());
            }
            const auto matched = mysql_update_rows_matched(result.info());
            if (!matched) {
                info_missing = true;
                return 0;
            }
            return static_cast<int64_t>(*matched);
        };
        auto outcome = run<int64_t>(sql, std::move(handler));
        if (outcome.has_error()) {
            return core::error_on(resource_, outcome.error());
        }
        if (info_missing) {
            return error(core::error_code_t::protocol_violation, "an UPDATE answered without its matched rows");
        }
        return write_answer_t{static_cast<std::uint64_t>(outcome.value()), generated_id};
    }

    core::result_wrapper_t<federation::discovered_tables_t>
    mysql_session_t::do_discover(const qualified_name_t& scope) {
        if (!scope.database.t.empty() || !scope.collection.t.empty()) {
            return discover_in(scope);
        }
        std::vector<std::string> databases;
        auto listed = [this, &databases](const ::boost::mysql::results& result) -> otterstax::asio_error_t {
            for (auto row : result.rows()) {
                if (row.size() == 0 || !row.at(0).is_string()) {
                    return error(core::error_code_t::protocol_violation, "the database listing is not a string column");
                }
                const auto view = row.at(0).as_string();
                databases.emplace_back(view.data(), view.size());
            }
            return otterstax::asio_error_t{};
        };
        auto query = otterstax::catalog::make_list_databases_query(resource_, backend_type_t::MySQL);
        if (auto failed = run<otterstax::asio_error_t>(query, listed); failed.contains_error()) {
            return failed;
        }
        federation::discovered_tables_t every(resource_);
        for (const auto& database : databases) {
            auto in_one = scope;
            in_one.database = core::dbname_t{database};
            auto found = discover_in(in_one);
            if (found.has_error()) {
                return found;
            }
            for (auto& table : found.value()) {
                every.push_back(std::move(table));
            }
        }
        return every;
    }

    core::result_wrapper_t<federation::discovered_tables_t>
    mysql_session_t::discover_in(const qualified_name_t& scope) {
        federation::discovered_tables_t out(resource_);
        auto probe = [this, &out](const qualified_name_t& table) -> core::error_t {
            auto schema_handler =
                [this, table, &out](const ::boost::mysql::results& result) -> otterstax::asio_error_t {
                auto schema = results_to_struct(resource_, result);
                if (schema.has_error()) {
                    return core::error_on(resource_, schema.error());
                }
                out.push_back(federation::discovered_table_t{table, std::move(schema.value())});
                return otterstax::asio_error_t{};
            };
            auto query = otterstax::catalog::make_schema_probe_query(resource_, table, backend_type_t::MySQL);
            if (query.has_error()) {
                return core::error_on(resource_, query.error());
            }
            return run<otterstax::asio_error_t>(query.value(), schema_handler);
        };
        if (!scope.collection.t.empty()) {
            if (auto failed = probe(scope); failed.contains_error()) {
                return failed;
            }
            return out;
        }
        auto list = otterstax::catalog::make_list_tables_query(resource_, backend_type_t::MySQL, scope.database.t);
        std::vector<std::string> names;
        auto list_handler = [this, &names](const ::boost::mysql::results& result) -> otterstax::asio_error_t {
            for (auto row : result.rows()) {
                if (row.size() == 0 || !row.at(0).is_string()) {
                    return error(core::error_code_t::protocol_violation, "the table listing is not a string column");
                }
                const auto view = row.at(0).as_string();
                names.emplace_back(view.data(), view.size());
            }
            return otterstax::asio_error_t{};
        };
        if (auto failed = run<otterstax::asio_error_t>(list, list_handler); failed.contains_error()) {
            return failed;
        }
        std::pmr::vector<std::pmr::string> failed_tables(resource_);
        for (const auto& name : names) {
            qualified_name_t table(scope.connection, scope.database, core::schema_t{}, core::relname_t{name});
            if (auto failed = probe(table); failed.contains_error()) {
                if (log_.is_valid()) {
                    log_->error("discover: {}.{}: {}", scope.database.t, name, failed.what.c_str());
                }
                failed_tables.emplace_back((scope.database.t + "." + name).c_str());
            }
        }
        if (!failed_tables.empty()) {
            return otterstax::catalog::make_discovery_error(resource_, failed_tables);
        }
        return out;
    }
} // namespace otterstax::backends::mysql
