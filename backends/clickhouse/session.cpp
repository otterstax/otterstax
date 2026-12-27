// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/clickhouse/session.hpp"

#include "backends/clickhouse/chunk_converter.hpp"
#include "backends/common/cast_fallback.hpp"
#include "catalog/discovery.hpp"
#include "utility/tracy_profiler.hpp"

#include <clickhouse/columns/string.h>

#include <algorithm>
#include <exception>
#include <unordered_map>
#include <utility>

namespace otterstax::backends::clickhouse {
    namespace {
        template<typename Callable>
        boost::asio::awaitable<core::result_wrapper_t<std::unique_ptr<components::vector::data_chunk_t>>>
        run_stream_with_owned_handler(ch::IConnector& connector, std::string_view query, Callable on_block) {
            co_return co_await connector.runQueryStream(query, ch::IConnector::stream_block_fn_t{on_block});
        }
    } // namespace

    std::vector<std::string> failed_mutations(std::string_view message) {
        OTX_ZONE_N("clickhouse::failed_mutations");
        constexpr std::string_view lead = "Exception happened during execution of mutation";
        constexpr std::string_view tail = "' with part '";
        std::vector<std::string> ids;
        auto at = message.find(lead);
        if (at == std::string_view::npos) {
            return ids;
        }
        at += lead.size();
        if (at < message.size() && message[at] == 's') {
            ++at;
        }
        if (message.substr(at, 2) != " '") {
            return ids;
        }
        at += 2;
        const auto end = message.find(tail, at);
        if (end == std::string_view::npos) {
            return ids;
        }
        auto list = message.substr(at, end - at);
        while (!list.empty()) {
            const auto comma = list.find(", ");
            ids.emplace_back(list.substr(0, comma));
            if (comma == std::string_view::npos) {
                break;
            }
            list.remove_prefix(comma + 2);
        }
        if (std::any_of(ids.begin(), ids.end(), [](const std::string& id) { return id.empty(); })) {
            ids.clear();
        }
        return ids;
    }

    clickhouse_session_t::clickhouse_session_t(std::pmr::memory_resource* resource,
                                               std::string log_label,
                                               std::unique_ptr<ch::IConnector> connector,
                                               const components::casts::cast_registry_t* casts)
        : scheduled_actor_session_t<clickhouse_session_t>(resource, std::move(log_label), casts)
        , connector_(std::move(connector)) {}

    clickhouse_session_t::~clickhouse_session_t() = default;

    actor_zeta::unique_future<void> clickhouse_session_t::dispatch_extra(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<clickhouse_session_t, &clickhouse_session_t::read>:
                co_await actor_zeta::dispatch(this, &clickhouse_session_t::read, msg);
                break;
            case actor_zeta::msg_id<clickhouse_session_t, &clickhouse_session_t::stream_read>:
                co_await actor_zeta::dispatch(this, &clickhouse_session_t::stream_read, msg);
                break;
            case actor_zeta::msg_id<clickhouse_session_t, &clickhouse_session_t::write>:
                co_await actor_zeta::dispatch(this, &clickhouse_session_t::write, msg);
                break;
            case actor_zeta::msg_id<clickhouse_session_t, &clickhouse_session_t::discover>:
                co_await actor_zeta::dispatch(this, &clickhouse_session_t::discover, msg);
                break;
            default:
                break;
        }
        co_return;
    }

    clickhouse_session_t::unique_future<clickhouse_session_t::rows_t>
    clickhouse_session_t::read(std::string sql,
                               std::vector<std::optional<std::string>> declared,
                               std::vector<components::types::complex_logical_type> target_types,
                               core::date::time_zone_t timezone,
                               bool as_answered,
                               backend_actor_t* waker) {
        OTX_ZONE_N("clickhouse_session::read");
        set_waker(waker);
        co_return execute_read(sql, declared, target_types, timezone, as_answered, 0);
    }

    clickhouse_session_t::unique_future<void>
    clickhouse_session_t::stream_read(std::string sql,
                                      std::vector<std::optional<std::string>> declared,
                                      std::vector<components::types::complex_logical_type> target_types,
                                      core::date::time_zone_t timezone,
                                      bool as_answered,
                                      stream_window_t* window,
                                      backend_actor_t* waker) {
        OTX_ZONE_N("clickhouse_session::stream_read");
        set_waker(waker);
        execute_stream_read(sql, declared, target_types, timezone, as_answered, 0, window);
        co_return;
    }

    clickhouse_session_t::unique_future<core::result_wrapper_t<write_answer_t>>
    clickhouse_session_t::write(std::string sql, write_kind_t kind, qualified_name_t table, backend_actor_t* waker) {
        OTX_ZONE_N("clickhouse_session::write");
        set_waker(waker);
        co_return execute_write(sql, kind, false, table);
    }

    clickhouse_session_t::unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
    clickhouse_session_t::discover(qualified_name_t scope, backend_actor_t* waker) {
        OTX_ZONE_N("clickhouse_session::discover");
        set_waker(waker);
        co_return discover_now(scope);
    }

    rows_answer_t clickhouse_session_t::do_read(
        const std::string& sql,
        const std::vector<std::optional<std::string>>& declared,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t) {
        if (casts_ == nullptr) {
            return error(core::error_code_t::internal_error, "ClickHouse session has no cast registry");
        }
        bool handler_called = false;
        rows_t converted{std::vector<components::vector::data_chunk_t>{}};
        // Use the data-query overload so mock connectors route reads separately from discovery.
        auto handler = [this, &sql, &declared, &target_types, timezone, as_answered, &handler_called, &converted](
                           const ch::select_result_t& result) -> std::unique_ptr<components::vector::data_chunk_t> {
            handler_called = true;
            converted = convert_blocks_to_pages(resource_,
                                                *casts_,
                                                sql,
                                                result.blocks,
                                                target_types,
                                                declared,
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
        return converted;
    }

    scheduled_session_base_t::stream_run_result_t clickhouse_session_t::do_stream_once(
        const std::string& sql,
        const std::vector<std::optional<std::string>>& declared,
        const std::vector<components::types::complex_logical_type>& target_types,
        core::date::time_zone_t timezone,
        bool as_answered,
        std::uint64_t,
        stream_window_t* window,
        std::chrono::steady_clock::time_point deadline) {
        using outcome_t = otterstax::query_result_t<std::unique_ptr<components::vector::data_chunk_t>>;
        bool handler_called = false;
        bool aborted = false;
        bool pushed_any = false;
        bool finished_error = false;
        std::size_t rows_seen = 0;
        core::error_t conversion_error{core::error_t::no_error()};

        auto is_cancelled = [window, &aborted]() -> bool {
            if (window->is_cancelled()) {
                aborted = true;
                return true;
            }
            return false;
        };
        auto emit = [this, window, deadline, &aborted, &pushed_any, &finished_error](
                        components::vector::data_chunk_t page) -> bool {
            if (window->is_cancelled()) {
                aborted = true;
                return false;
            }
            switch (window->push(std::move(page), deadline)) {
                case push_status_t::ok:
                    pushed_any = true;
                    return true;
                case push_status_t::cancelled:
                    aborted = true;
                    return false;
                case push_status_t::timed_out:
                    window->finish_error(
                        error(core::error_code_t::io_error, "stream window push timed out while waiting for consumer"));
                    finished_error = true;
                    aborted = true;
                    return false;
            }
            return false;
        };
        auto on_block = [this,
                         &sql,
                         &declared,
                         &target_types,
                         timezone,
                         as_answered,
                         window,
                         &handler_called,
                         &aborted,
                         &rows_seen,
                         &conversion_error,
                         &is_cancelled,
                         &emit](const ::clickhouse::Block& block) -> bool {
            handler_called = true;
            if (window->is_cancelled()) {
                aborted = true;
                return false;
            }
            auto err = convert_block_to_pages(resource_,
                                              *casts_,
                                              sql,
                                              block,
                                              rows_seen,
                                              target_types,
                                              declared,
                                              timezone,
                                              as_answered,
                                              otterstax::function_ref_t<bool()>{is_cancelled},
                                              otterstax::function_ref_t<bool(components::vector::data_chunk_t)>{emit});
            if (err.contains_error()) {
                conversion_error = std::move(err);
                aborted = true;
                return false;
            }
            if (aborted) {
                return false;
            }
            rows_seen += block.GetRowCount();
            return true;
        };

        outcome_t outcome{error(core::error_code_t::io_error, "stream query did not run")};
        try {
            auto future = otterstax::spawn_marshaled<std::unique_ptr<components::vector::data_chunk_t>>(
                io_,
                run_stream_with_owned_handler(*connector_, sql, std::move(on_block)),
                resource_);
            io_.restart();
            io_.run();
            outcome = future.get();
        } catch (const std::exception& e) {
            return stream_run_result_t{
                error(core::error_code_t::io_error, std::string{"the statement failed: "} + e.what()),
                aborted,
                pushed_any,
                finished_error,
                false};
        }
        if (conversion_error.contains_error()) {
            return stream_run_result_t{std::move(conversion_error), aborted, pushed_any, finished_error, false};
        }
        if (outcome.has_error()) {
            return stream_run_result_t{core::error_on(resource_, outcome.error()),
                                       aborted,
                                       pushed_any,
                                       finished_error,
                                       false};
        }
        if (!handler_called && outcome.value()) {
            auto adapted = adapt_preloaded_chunk(resource_,
                                                 *casts_,
                                                 sql,
                                                 target_types,
                                                 timezone,
                                                 as_answered,
                                                 std::move(*outcome.value()));
            if (adapted.has_error()) {
                return stream_run_result_t{adapted.error(), aborted, pushed_any, finished_error, false};
            }
            for (auto& page : adapted.value()) {
                if (window->is_cancelled()) {
                    aborted = true;
                    break;
                }
                if (!emit(std::move(page))) {
                    break;
                }
            }
        }
        return stream_run_result_t{core::error_t::no_error(), aborted, pushed_any, finished_error, false};
    }

    core::result_wrapper_t<write_answer_t>
    clickhouse_session_t::do_write(const std::string& sql, write_kind_t kind, const qualified_name_t& table) {
        const bool insert = kind == write_kind_t::insert;
        auto handler = [insert](const ch::select_result_t& result) -> int64_t {
            return insert ? static_cast<int64_t>(result.written_rows) : int64_t{0};
        };
        auto outcome = run<int64_t>(sql, std::move(handler));
        if (outcome.has_error()) {
            auto failed = core::error_on(resource_, outcome.error());
            if (insert) {
                return failed;
            }
            return kill_failed_mutation(sql, table, std::move(failed));
        }
        return write_answer_t{static_cast<std::uint64_t>(outcome.value()), 0};
    }

    core::error_t clickhouse_session_t::kill_failed_mutation(const std::string& sql,
                                                             const qualified_name_t& table,
                                                             core::error_t failed) {
        OTX_ZONE_N("clickhouse_session::kill_failed_mutation");
        // Search only past the statement text so literals inside the SQL are ignored.
        const std::string_view what{failed.what.data(), failed.what.size()};
        const auto statement = what.find(sql);
        const auto ids =
            failed_mutations(statement == std::string_view::npos ? what : what.substr(statement + sql.size()));
        if (ids.empty() || table.database.t.empty() || table.collection.t.empty()) {
            return failed;
        }
        const auto with = [this, &failed](const std::string& note) {
            return core::error_t{
                failed.type,
                std::pmr::string{(std::string{failed.what.data(), failed.what.size()} + note).c_str(), resource_}};
        };
        if (ids.size() > 1) {
            std::string listed;
            for (const auto& id : ids) {
                listed += (listed.empty() ? "" : ", ") + id;
            }
            return with("; ClickHouse names the mutations " + listed +
                        " as failed together and does not say which one this statement's is: none was killed "
                        "(KILL MUTATION by hand)");
        }
        std::string kill = "KILL MUTATION WHERE database = ";
        kill += otterstax::catalog::escape_sql_literal(resource_, table.database.t, backend_type_t::ClickHouse);
        kill += " AND table = ";
        kill += otterstax::catalog::escape_sql_literal(resource_, table.collection.t, backend_type_t::ClickHouse);
        kill += " AND mutation_id = ";
        kill += otterstax::catalog::escape_sql_literal(resource_, ids.front(), backend_type_t::ClickHouse);
        if (log_.is_valid()) {
            log_->warn("{}: the mutation {} of {}.{} failed, killing it: \"{}\"",
                       log_label_,
                       ids.front(),
                       table.database.t,
                       table.collection.t,
                       kill);
        }
        auto ok = [](const ch::select_result_t&) -> otterstax::asio_error_t { return otterstax::asio_error_t{}; };
        if (auto refused = run<otterstax::asio_error_t>(kill, ok); refused.contains_error()) {
            return with("; the failed mutation " + ids.front() + " was not killed, ClickHouse retries it: " +
                        std::string{refused.what.data(), refused.what.size()});
        }
        return failed;
    }

    core::result_wrapper_t<federation::discovered_tables_t>
    clickhouse_session_t::do_discover(const qualified_name_t& scope) {
        if (!scope.database.t.empty()) {
            return discover_in(scope);
        }
        std::vector<std::string> databases;
        auto listed = [this, &databases](const ch::select_result_t& result) -> otterstax::asio_error_t {
            for (const auto& block : result.blocks) {
                if (block.GetRowCount() == 0) {
                    continue;
                }
                auto column = block[0]->As<::clickhouse::ColumnString>();
                if (!column) {
                    return error(core::error_code_t::protocol_violation, "the database listing is not a string column");
                }
                for (std::size_t i = 0; i < block.GetRowCount(); ++i) {
                    auto view = column->At(i);
                    databases.emplace_back(view.data(), view.size());
                }
            }
            return otterstax::asio_error_t{};
        };
        auto query = otterstax::catalog::make_list_databases_query(resource_, backend_type_t::ClickHouse);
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
    clickhouse_session_t::discover_in(const qualified_name_t& scope) {
        const std::string& database = scope.database.t;
        federation::discovered_tables_t out(resource_);
        auto probe = [this, &out, &scope, &database](const std::string& name) -> core::error_t {
            std::unordered_map<std::string, std::string> types;
            auto types_handler = [this, &types](const ch::select_result_t& columns) -> otterstax::asio_error_t {
                for (const auto& block : columns.blocks) {
                    if (block.GetRowCount() == 0) {
                        continue;
                    }
                    if (block.GetColumnCount() < 2) {
                        return error(core::error_code_t::protocol_violation,
                                     "system.columns answered with " + std::to_string(block.GetColumnCount()) +
                                         " column(s) instead of (name, type)");
                    }
                    auto names = block[0]->As<::clickhouse::ColumnString>();
                    auto declared = block[1]->As<::clickhouse::ColumnString>();
                    if (!names || !declared) {
                        return error(core::error_code_t::protocol_violation,
                                     "system.columns answered with non-string name / type columns");
                    }
                    for (std::size_t i = 0; i < block.GetRowCount(); ++i) {
                        types.insert_or_assign(std::string(names->At(i)), std::string(declared->At(i)));
                    }
                }
                return otterstax::asio_error_t{};
            };
            auto types_query = otterstax::catalog::make_named_types_query(resource_, database, name);
            if (auto failed = run<otterstax::asio_error_t>(types_query, types_handler); failed.contains_error()) {
                return failed;
            }
            qualified_name_t table(scope.connection, core::dbname_t{database}, core::schema_t{}, core::relname_t{name});
            auto schema_handler =
                [this, &table, &types, &out](const ch::select_result_t& result) -> otterstax::asio_error_t {
                if (result.blocks.empty() || result.blocks[0].GetColumnCount() == 0) {
                    return error(core::error_code_t::protocol_violation,
                                 "the schema probe returned no columns for " + table.database.t + "." +
                                     table.collection.t);
                }
                out.push_back(
                    federation::discovered_table_t{table, block_to_struct(resource_, result.blocks[0], types), types});
                return otterstax::asio_error_t{};
            };
            auto query = otterstax::catalog::make_schema_probe_query(resource_, table, backend_type_t::ClickHouse);
            if (query.has_error()) {
                return core::error_on(resource_, query.error());
            }
            return run<otterstax::asio_error_t>(query.value(), schema_handler);
        };
        if (!scope.collection.t.empty()) {
            if (auto failed = probe(scope.collection.t); failed.contains_error()) {
                return failed;
            }
            return out;
        }
        auto list = otterstax::catalog::make_list_tables_query(resource_, backend_type_t::ClickHouse, database);
        std::vector<std::string> names;
        auto list_handler = [this, &names](const ch::select_result_t& listed) -> otterstax::asio_error_t {
            for (const auto& block : listed.blocks) {
                if (block.GetRowCount() == 0) {
                    continue;
                }
                auto column = block[0]->As<::clickhouse::ColumnString>();
                if (!column) {
                    return error(core::error_code_t::protocol_violation, "the table listing is not a string column");
                }
                for (std::size_t i = 0; i < block.GetRowCount(); ++i) {
                    auto view = column->At(i);
                    names.emplace_back(view.data(), view.size());
                }
            }
            return otterstax::asio_error_t{};
        };
        if (auto failed = run<otterstax::asio_error_t>(list, list_handler); failed.contains_error()) {
            return failed;
        }
        std::pmr::vector<std::pmr::string> failed_tables(resource_);
        for (const auto& name : names) {
            if (auto failed = probe(name); failed.contains_error()) {
                if (log_.is_valid()) {
                    log_->error("discover: {}.{}: {}", database, name, failed.what.c_str());
                }
                failed_tables.emplace_back((database + "." + name).c_str());
            }
        }
        if (!failed_tables.empty()) {
            return otterstax::catalog::make_discovery_error(resource_, failed_tables);
        }
        return out;
    }
} // namespace otterstax::backends::clickhouse
