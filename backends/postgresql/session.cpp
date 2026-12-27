// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/postgresql/session.hpp"

#include "backends/common/cast_fallback.hpp"
#include "catalog/discovery.hpp"
#include "utility/tracy_profiler.hpp"

#include <charconv>
#include <tuple>
#include <utility>

namespace otterstax::backends::postgresql {
    bool pg_commit_rolled_back(std::string_view command_status) noexcept { return command_status == "ROLLBACK"; }

    pg_session_t::pg_session_t(std::pmr::memory_resource* resource,
                               std::string log_label,
                               std::unique_ptr<pg::IConnector> connector,
                               const components::casts::cast_registry_t* casts)
        : scheduled_actor_session_t<pg_session_t>(resource, std::move(log_label), casts)
        , connector_(std::move(connector)) {}

    pg_session_t::~pg_session_t() = default;

    actor_zeta::unique_future<void> pg_session_t::dispatch_extra(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<pg_session_t, &pg_session_t::read>:
                co_await actor_zeta::dispatch(this, &pg_session_t::read, msg);
                break;
            case actor_zeta::msg_id<pg_session_t, &pg_session_t::stream_read>:
                co_await actor_zeta::dispatch(this, &pg_session_t::stream_read, msg);
                break;
            case actor_zeta::msg_id<pg_session_t, &pg_session_t::write>:
                co_await actor_zeta::dispatch(this, &pg_session_t::write, msg);
                break;
            case actor_zeta::msg_id<pg_session_t, &pg_session_t::step>:
                co_await actor_zeta::dispatch(this, &pg_session_t::step, msg);
                break;
            case actor_zeta::msg_id<pg_session_t, &pg_session_t::discover>:
                co_await actor_zeta::dispatch(this, &pg_session_t::discover, msg);
                break;
            default:
                break;
        }
        co_return;
    }

    core::error_t pg_session_t::do_check_session() {
        OTX_ZONE_N("pg_session::check_session");
        // Enforce ISO/postgres/UTC so convert_result_to_pages parses dates, times, and intervals unambiguously.
        auto set = run<otterstax::asio_error_t>(
            "SET DateStyle = ISO; SET IntervalStyle = postgres; SET TimeZone = 'UTC'",
            [](PGresult*) { return otterstax::asio_error_t{}; });
        if (set.contains_error()) {
            connector_->close();
            reopen_ = true;
            return error(set.type,
                         "the session's DateStyle / IntervalStyle / TimeZone could not be set: " +
                             std::string{set.what.data(), set.what.size()});
        }
        return core::error_t::no_error();
    }

    void pg_session_t::do_note_failure(const core::error_t& failed) {
        if (!txn_.in_transaction || txn_.is_broken() || !failed.contains_error()) {
            return;
        }
        txn_.broken_savepoints = txn_.savepoints.size();
        txn_.broken_code = failed.type;
        txn_.broken_what.assign(failed.what.data(), failed.what.size());
    }

    core::error_t pg_session_t::do_broken_error(std::string_view what) const {
        return error(core::error_code_t::transaction_finalized,
                     std::string{what} + " refused: a statement of the backend transaction failed (" +
                         txn_.broken_what + "); only its ROLLBACK or a ROLLBACK TO a savepoint set before it runs");
    }

    core::error_t pg_session_t::do_execute(std::string_view sql) {
        if (log_.is_valid()) {
            log_->debug("{}: \"{}\"", log_label_, sql);
        }
        return run<otterstax::asio_error_t>(sql, [](PGresult*) { return otterstax::asio_error_t{}; });
    }

    core::error_t pg_session_t::do_commit() {
        if (log_.is_valid()) {
            log_->debug("{}: \"COMMIT\"", log_label_);
        }
        auto handler = [this](PGresult* result) -> otterstax::asio_error_t {
            const char* status = result == nullptr ? nullptr : PQcmdStatus(result);
            if (status != nullptr && pg_commit_rolled_back(status)) {
                return error(core::error_code_t::transaction_finalized,
                             "COMMIT was answered ROLLBACK: the server had aborted the transaction, nothing of it "
                             "was kept");
            }
            return otterstax::asio_error_t{};
        };
        return run<otterstax::asio_error_t>("COMMIT", std::move(handler));
    }

    core::error_t pg_session_t::do_step(transaction_step_t step, std::string savepoint) {
        return run_sql_transaction_step(txn_, step, std::move(savepoint), "BEGIN", '"', true);
    }

    core::error_t pg_session_t::fetch_enums() {
        OTX_ZONE_N("pg_session::fetch_enums");
        const std::string query =
            "SELECT t.oid, t.typname, e.enumlabel FROM pg_type t JOIN pg_enum e ON e.enumtypid = "
            "t.oid WHERE t.typtype = 'e' ORDER BY t.oid, e.enumsortorder;";
        pg_enum_oid_map map;
        auto handler = [this, &map](PGresult* result) -> otterstax::asio_error_t {
            if (result == nullptr) {
                return error(core::error_code_t::io_error, "the pg_enum query produced no result");
            }
            const int rows = PQntuples(result);
            for (int i = 0; i < rows; ++i) {
                const char* oid_text = PQgetvalue(result, i, 0);
                const char* typname = PQgetvalue(result, i, 1);
                const char* label = PQgetvalue(result, i, 2);
                if (oid_text == nullptr || typname == nullptr || label == nullptr) {
                    return error(core::error_code_t::protocol_violation,
                                 "pg_enum row " + std::to_string(i) + " has a NULL oid, typname or label");
                }
                unsigned int oid = 0;
                const std::string_view text{oid_text};
                auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), oid);
                if (ec != std::errc{} || end != text.data() + text.size()) {
                    return error(core::error_code_t::protocol_violation,
                                 "pg_enum row " + std::to_string(i) + " has a non-numeric oid '" + oid_text + "'");
                }
                auto& descriptor = map[oid];
                if (descriptor.typname.empty()) {
                    descriptor.typname = typname;
                }
                descriptor.values.emplace_back(label);
            }
            return otterstax::asio_error_t{};
        };
        if (auto failed = run<otterstax::asio_error_t>(query, std::move(handler)); failed.contains_error()) {
            return failed;
        }
        enums_ = std::move(map);
        return core::error_t::no_error();
    }

    pg_session_t::unique_future<pg_session_t::rows_t>
    pg_session_t::read(std::string sql,
                       std::vector<components::types::complex_logical_type> target_types,
                       core::date::time_zone_t timezone,
                       bool as_answered,
                       std::uint64_t metadata,
                       backend_actor_t* waker) {
        OTX_ZONE_N("pg_session::read");
        set_waker(waker);
        co_return execute_read(sql, {}, target_types, timezone, as_answered, metadata);
    }

    pg_session_t::unique_future<void>
    pg_session_t::stream_read(std::string sql,
                              std::vector<components::types::complex_logical_type> target_types,
                              core::date::time_zone_t timezone,
                              bool as_answered,
                              std::uint64_t metadata,
                              stream_window_t* window,
                              backend_actor_t* waker) {
        OTX_ZONE_N("pg_session::stream_read");
        set_waker(waker);
        execute_stream_read(sql, {}, target_types, timezone, as_answered, metadata, window);
        co_return;
    }

    pg_session_t::unique_future<core::result_wrapper_t<write_answer_t>>
    pg_session_t::write(std::string sql, backend_actor_t* waker) {
        OTX_ZONE_N("pg_session::write");
        set_waker(waker);
        co_return execute_write(sql, write_kind_t::insert, false, {});
    }

    pg_session_t::unique_future<core::error_t>
    pg_session_t::step(transaction_step_t step, std::string savepoint, backend_actor_t* waker) {
        OTX_ZONE_N("pg_session::step");
        set_waker(waker);
        co_return do_step(step, std::move(savepoint));
    }

    pg_session_t::unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
    pg_session_t::discover(qualified_name_t scope, backend_actor_t* waker) {
        OTX_ZONE_N("pg_session::discover");
        set_waker(waker);
        co_return discover_now(scope);
    }

    rows_answer_t pg_session_t::do_read(
        const std::string& sql,
        const std::vector<std::optional<std::string>>&,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t metadata) {
        if (casts_ == nullptr) {
            return error(core::error_code_t::internal_error, "PostgreSQL session has no cast registry");
        }
        if (metadata != enums_metadata_) {
            if (auto failed = fetch_enums(); failed.contains_error()) {
                return failed;
            }
            enums_metadata_ = metadata;
        }
        bool handler_called = false;
        rows_t converted{std::vector<components::vector::data_chunk_t>{}};
        // Use the data-query overload so mock connectors route reads separately from discovery.
        auto handler = [this, &sql, &target_types, timezone, as_answered, &handler_called, &converted](
                           PGresult* result) -> std::unique_ptr<components::vector::data_chunk_t> {
            handler_called = true;
            converted = convert_result_to_pages(resource_,
                                                *casts_,
                                                sql,
                                                result,
                                                enums_,
                                                target_types,
                                                timezone,
                                                as_answered);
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

    scheduled_session_base_t::stream_run_result_t pg_session_t::do_stream_once(
        const std::string& sql,
        const std::vector<std::optional<std::string>>&,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t metadata,
        stream_window_t* window,
        std::chrono::steady_clock::time_point deadline) {
        bool emitted_any = false;
        if (metadata != enums_metadata_) {
            if (auto failed = fetch_enums(); failed.contains_error()) {
                return stream_run_result_t{std::move(failed), false, false, false, false};
            }
            enums_metadata_ = metadata;
        }
        auto push_page = [&](components::vector::data_chunk_t page) -> std::pair<pg::stream_step_t, core::error_t> {
            const auto status = window->push(std::move(page), deadline);
            if (status == push_status_t::ok) {
                emitted_any = true;
                return {pg::stream_step_t::keep_going, core::error_t::no_error()};
            }
            if (status == push_status_t::cancelled) {
                return {pg::stream_step_t::stop_cancel, core::error_t::no_error()};
            }
            return {pg::stream_step_t::stop_error,
                    error(core::error_code_t::io_error, "stream timed out waiting for consumer")};
        };

        pg_stream_accumulator_t acc(resource_, *casts_, sql, enums_, target_types, timezone, as_answered);
        core::error_t callback_err = core::error_t::no_error();

        auto should_cancel = [window]() { return window->is_cancelled(); };
        auto on_result = [&](PGresult* res) -> pg::stream_step_t {
            if (!acc.initialized()) {
                if (auto err = acc.init(res); err.contains_error()) {
                    callback_err = std::move(err);
                    return pg::stream_step_t::stop_error;
                }
            }
            const ExecStatusType st = PQresultStatus(res);
            if (st == PGRES_SINGLE_TUPLE) {
                if (auto err = acc.append_row(res); err.contains_error()) {
                    callback_err = std::move(err);
                    return pg::stream_step_t::stop_error;
                }
                if (acc.page_full()) {
                    auto page = acc.take_page();
                    if (page.has_error()) {
                        callback_err = page.error();
                        return pg::stream_step_t::stop_error;
                    }
                    auto [step, push_err] = push_page(std::move(page.value()));
                    if (push_err.contains_error()) {
                        callback_err = std::move(push_err);
                    }
                    return step;
                }
                return pg::stream_step_t::keep_going;
            }
            if (st == PGRES_TUPLES_OK && acc.has_rows()) {
                auto page = acc.take_page();
                if (page.has_error()) {
                    callback_err = page.error();
                    return pg::stream_step_t::stop_error;
                }
                auto [step, push_err] = push_page(std::move(page.value()));
                if (push_err.contains_error()) {
                    callback_err = std::move(push_err);
                }
                return step;
            }
            return pg::stream_step_t::keep_going;
        };

        const auto result =
            connector_->streamQuery(sql,
                                    txn_.in_transaction,
                                    deadline,
                                    otterstax::function_ref_t<bool()>{should_cancel},
                                    otterstax::function_ref_t<pg::stream_step_t(PGresult*)>{on_result});
        if (result.outcome == pg::stream_outcome_t::unsupported) {
            auto pages = do_read(sql, {}, target_types, timezone, as_answered, metadata);
            if (pages.has_error()) {
                return stream_run_result_t{pages.error(), false, emitted_any, false, false};
            }
            for (auto& page : pages.value()) {
                auto [step, push_err] = push_page(std::move(page));
                if (step == pg::stream_step_t::stop_cancel) {
                    return stream_run_result_t{core::error_t::no_error(), true, emitted_any, false, false};
                }
                if (push_err.contains_error()) {
                    return stream_run_result_t{std::move(push_err), true, emitted_any, false, false};
                }
            }
            return stream_run_result_t{core::error_t::no_error(), false, emitted_any, false, false};
        }
        if (callback_err.contains_error()) {
            return stream_run_result_t{std::move(callback_err), true, emitted_any, false, result.connection_dropped};
        }
        if (result.error.contains_error()) {
            return stream_run_result_t{result.error, false, emitted_any, false, result.connection_dropped};
        }
        if (result.outcome == pg::stream_outcome_t::cancelled) {
            return stream_run_result_t{core::error_t::no_error(), true, emitted_any, false, result.connection_dropped};
        }
        if (result.outcome == pg::stream_outcome_t::timed_out) {
            return stream_run_result_t{error(core::error_code_t::io_error, "PostgreSQL stream query timed out"),
                                       false,
                                       emitted_any,
                                       false,
                                       result.connection_dropped};
        }
        return stream_run_result_t{core::error_t::no_error(), false, emitted_any, false, result.connection_dropped};
    }

    core::result_wrapper_t<write_answer_t>
    pg_session_t::do_write(const std::string& sql, write_kind_t, const qualified_name_t&) {
        auto handler = [](PGresult* result) -> int64_t {
            const char* tuples = result == nullptr ? nullptr : PQcmdTuples(result);
            if (tuples == nullptr || *tuples == '\0') {
                return 0;
            }
            int64_t count = 0;
            const std::string_view text{tuples};
            const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), count);
            std::ignore = end;
            std::ignore = ec;
            return count;
        };
        auto outcome = run<int64_t>(sql, std::move(handler));
        if (outcome.has_error()) {
            return core::error_on(resource_, outcome.error());
        }
        return write_answer_t{static_cast<std::uint64_t>(outcome.value()), 0};
    }

    core::result_wrapper_t<federation::discovered_tables_t>
    pg_session_t::do_discover(const qualified_name_t& scope) {
        if (auto failed = fetch_enums(); failed.contains_error()) {
            return failed;
        }
        federation::discovered_tables_t out(resource_);
        auto probe = [this, &out](const qualified_name_t& table) -> core::error_t {
            auto schema_handler = [this, table, &out](PGresult* result) -> otterstax::asio_error_t {
                out.push_back(federation::discovered_table_t{table, result_to_struct(resource_, result, enums_)});
                return otterstax::asio_error_t{};
            };
            auto query = otterstax::catalog::make_schema_probe_query(resource_, table, backend_type_t::PostgreSQL);
            if (query.has_error()) {
                return core::error_on(resource_, query.error());
            }
            return run<otterstax::asio_error_t>(query.value(), std::move(schema_handler));
        };
        if (!scope.collection.t.empty() && !scope.schema.t.empty()) {
            if (auto failed = probe(scope); failed.contains_error()) {
                return failed;
            }
            return out;
        }
        auto list = otterstax::catalog::make_list_tables_query(resource_, backend_type_t::PostgreSQL, scope.schema.t);
        std::vector<std::pair<std::string, std::string>> names;
        auto list_handler = [this, &names, &scope](PGresult* result) -> otterstax::asio_error_t {
            if (result == nullptr || (PQntuples(result) > 0 && PQnfields(result) != 2)) {
                return error(core::error_code_t::protocol_violation,
                             "the information_schema listing did not answer (table_schema, table_name)");
            }
            for (int i = 0; i < PQntuples(result); ++i) {
                std::string table{PQgetvalue(result, i, 1)};
                if (!scope.collection.t.empty() && table != scope.collection.t) {
                    continue;
                }
                names.emplace_back(std::string{PQgetvalue(result, i, 0)}, std::move(table));
            }
            return otterstax::asio_error_t{};
        };
        if (auto failed = run<otterstax::asio_error_t>(list, std::move(list_handler)); failed.contains_error()) {
            return failed;
        }
        std::pmr::vector<std::pmr::string> failed_tables(resource_);
        for (const auto& [schema, name] : names) {
            qualified_name_t table = scope;
            table.schema = schema;
            table.collection = name;
            if (auto failed = probe(table); failed.contains_error()) {
                if (log_.is_valid()) {
                    log_->error("discover: {}.{}: {}", schema, name, failed.what.c_str());
                }
                failed_tables.emplace_back((schema + "." + name).c_str());
            }
        }
        if (!failed_tables.empty()) {
            return otterstax::catalog::make_discovery_error(resource_, failed_tables);
        }
        return out;
    }
} // namespace otterstax::backends::postgresql
