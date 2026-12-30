// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/backend_actor.hpp"

#include "backends/common/backend_pool.hpp"
#include "backends/common/explain_support.hpp"
#include "backends/common/stream_window.hpp"
#include "otterbrix/query_generation/sql_query_generator.hpp"
#include "utility/tracy_profiler.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

namespace otterstax::backends {
    namespace {
        constexpr auto k_safety_interval = std::chrono::seconds(1);
        constexpr auto k_failure_kept = std::chrono::seconds(60);
        constexpr std::uint64_t k_estimated_rows = 1000;
        // UTC, which every backend session runs in whatever the client's zone is: a wall clock a backend
        // answers for an instant (MySQL's DATETIME), or an instant for a wall clock (ClickHouse's DateTime64).
        const core::date::time_zone_t backend_session_zone{};

        [[nodiscard]] const char* loop_name_for(backend_type_t kind) noexcept {
            switch (kind) {
                case backend_type_t::ClickHouse:
                    return "ch_actor";
                case backend_type_t::PostgreSQL:
                    return "pg_actor";
                case backend_type_t::MySQL:
                    return "mysql_actor";
            }
            return "backend_actor";
        }
    } // namespace

    backend_actor_t::backend_actor_t(std::pmr::memory_resource* resource,
                                     alias_t alias,
                                     session_id_t registration_session,
                                     backend_pool_t& backend_pool)
        : backend_actor_t(resource,
                          alias,
                          std::move(registration_session),
                          backend_pool,
                          dialect_capabilities_for(alias.kind)) {}

    backend_actor_t::backend_actor_t(std::pmr::memory_resource* resource,
                                     alias_t alias,
                                     session_id_t registration_session,
                                     backend_pool_t& backend_pool,
                                     dialect_capabilities_t capabilities)
        : resource_(resource)
        , alias_(std::move(alias))
        , folded_name_(federation::fold_identifier(alias_.name))
        , capabilities_(capabilities)
        , registration_session_(std::move(registration_session))
        , backend_pool_(backend_pool) {
        backend_pool_.add_owner(this);
        construction_error_ =
            loop_thread_.start<backend_actor_t, &backend_actor_t::loop_body>(
                resource_,
                loop_name_for(alias_.kind),
                this);
    }

    backend_actor_t::~backend_actor_t() {
        running_.store(false, std::memory_order_release);
        wake();
        loop_thread_.join();
        for (auto& [id, cursor] : cursors_) {
            std::ignore = id;
            if (cursor.window) {
                cursor.window->cancel();
                backend_pool_.unregister_stream_window(cursor.window.get());
            }
        }
        for (auto& window : closing_cursors_) {
            if (window) {
                window->cancel();
                backend_pool_.unregister_stream_window(window.get());
            }
        }
        in_flight_.clear();
        reads_.clear();
        streams_.clear();
        cursors_.clear();
        closing_cursors_.clear();
        // Pool outlives actors (backend_group_t declaration order): drop pins/waiters before destruction.
        backend_pool_.drop_owner(this);
        std::lock_guard guard(mutex_);
        for (auto* raw : inbox_) {
            actor_zeta::mailbox::message_ptr drained{raw};
        }
        inbox_.clear();
    }

    void backend_actor_t::wake() noexcept {
        {
            std::lock_guard guard(mutex_);
            poked_ = true;
        }
        cv_.notify_one();
    }

    components::planner::backend_address_t backend_actor_t::backend_address() noexcept {
        return components::planner::backend_address_t{folded_name_, address(), capabilities_.max_rows_per_write};
    }

    void backend_actor_t::set_names_table(oid_t oid) {
        std::lock_guard guard(tables_mutex_);
        names_table_ = oid;
    }

    void backend_actor_t::load_tables(std::vector<registered_table_t> tables) {
        std::lock_guard guard(tables_mutex_);
        for (auto& tbl : tables) {
            const auto oid = tbl.oid;
            tables_[oid] = std::move(tbl);
        }
    }

    void backend_actor_t::stage_table(registered_table_t tbl) {
        std::lock_guard guard(tables_mutex_);
        auto key = federation::fold_identifier(tbl.name.to_string());
        staged_tables_[std::move(key)] = std::move(tbl);
    }

    void backend_actor_t::stage_column(oid_t tbl, std::string name, std::string remote, std::string remote_type) {
        std::lock_guard guard(tables_mutex_);
        staged_columns_[{tbl, std::move(name)}] = {std::move(remote), std::move(remote_type)};
    }

    void backend_actor_t::unstage_table(const qualified_name_t& name) {
        std::lock_guard guard(tables_mutex_);
        staged_tables_.erase(federation::fold_identifier(name.to_string()));
    }

    void backend_actor_t::unstage_column(oid_t tbl, const std::string& name) {
        std::lock_guard guard(tables_mutex_);
        staged_columns_.erase({tbl, name});
    }

    std::optional<registered_table_t> backend_actor_t::table(oid_t oid) const {
        std::lock_guard guard(tables_mutex_);
        auto found = tables_.find(oid);
        if (found == tables_.end()) {
            return std::nullopt;
        }
        return found->second;
    }

    void backend_actor_t::set_peers(std::vector<backend_actor_t*> peers) {
        std::lock_guard guard(peers_mutex_);
        peers_ = std::move(peers);
    }

    void backend_actor_t::set_checkout_timeout(std::chrono::milliseconds timeout) noexcept {
        checkout_timeout_ms_.store(timeout.count(), std::memory_order_relaxed);
    }

    void backend_actor_t::set_unreachable_interval(std::chrono::milliseconds interval) noexcept {
        backend_pool_.set_unreachable_interval(interval);
    }

    std::size_t backend_actor_t::pinned() const noexcept { return backend_pool_.pinned_by(this); }
    std::size_t backend_actor_t::waiting() const noexcept { return backend_pool_.waiting_by(this); }

    backend_actor_t::unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
    backend_actor_t::send_discover(qualified_name_t scope) {
        return actor_zeta::send(this, &backend_actor_t::discover, std::move(scope)).second;
    }

    backend_actor_t::unique_future<void> backend_actor_t::send_end_session(session_id_t session) {
        return actor_zeta::send(this, &backend_actor_t::end_session, std::move(session)).second;
    }

    backend_actor_t::unique_future<void>
    backend_actor_t::send_fail_statement(std::uint64_t transaction_id, std::uint64_t command_id, core::error_t why) {
        return actor_zeta::send(this,
                                &backend_actor_t::fail_statement,
                                transaction_id,
                                command_id,
                                std::move(why))
            .second;
    }

    backend_actor_t::unique_future<void> backend_actor_t::send_begin_explain(session_id_t session) {
        return actor_zeta::send(this, &backend_actor_t::begin_explain, std::move(session)).second;
    }

    backend_actor_t::unique_future<std::vector<otterstax::explain::scan_t>>
    backend_actor_t::send_end_explain(session_id_t session) {
        return actor_zeta::send(this, &backend_actor_t::end_explain, std::move(session)).second;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<otterstax::explain::scan_t>>
    backend_actor_t::send_explain_insert(std::string relation, otterstax::explain::insert_t insert) {
        return actor_zeta::send(this,
                                &backend_actor_t::explain_insert,
                                std::move(relation),
                                std::move(insert))
            .second;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
    backend_actor_t::storage_fetch_next_batch(execution_context_t ctx,
                             oid_t table_oid,
                             std::uint64_t cursor_id,
                             std::int64_t limit,
                             std::vector<std::size_t> projected_cols) {
        const auto statement = statement_of(ctx.txn);
        {
            OTX_ZONE_N("backend_actor::storage_fetch_next_batch");
            if (cursor_id != 0) {
                if (is_stream_cursor(cursor_id)) {
                    auto page = co_await next_page_async(cursor_id);
                    if (page.has_error()) {
                        report_failure(statement, page.error());
                    }
                    co_return page;
                }
                co_return next_page(cursor_id);
            }
            if (auto failed = failure_of(statement); failed.contains_error()) {
                co_return failed;
            }
        }
        auto page = co_await open_scan(ctx.session, table_oid, limit, std::move(projected_cols), ctx.txn);
        if (page.has_error()) {
            report_failure(statement, page.error());
        }
        co_return page;
    }

    backend_actor_t::unique_future<void> backend_actor_t::storage_close_cursor(execution_context_t, oid_t, std::uint64_t cursor_id) {
        OTX_ZONE_N("backend_actor::storage_close_cursor");
        close_cursor(cursor_id);
        co_return;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<std::uint64_t>> backend_actor_t::storage_total_rows(execution_context_t, oid_t) {
        OTX_ZONE_N("backend_actor::storage_total_rows");
        co_return k_estimated_rows;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::write_receipt_t>>
    backend_actor_t::storage_append(execution_context_t ctx,
                   oid_t table_oid,
                   std::pmr::vector<oid_t> attoids,
                   std::pmr::vector<components::vector::data_chunk_t> data,
                   services::disk::insert_defaults_t defaults,
                   bool returning) {
        std::optional<std::uint64_t> transaction;
        std::vector<step_t> steps;
        std::vector<std::string> statements;
        std::vector<components::types::complex_logical_type> types;
        {
            OTX_ZONE_N("backend_actor::storage_append");
            auto tbl = table(table_oid);
            if (!tbl) {
                co_return make_error(core::error_code_t::undefined_object,
                                     "the backend of OtterStax has no table of oid " +
                                         std::to_string(static_cast<std::uint32_t>(table_oid)));
            }
            if (auto refused = refused_write(ctx, returning); refused.contains_error()) {
                co_return refused;
            }
            tbl->columns = visible_columns(*tbl, ctx.txn.transaction_id);
            struct column_write_t {
                std::string_view name;
                std::size_t chunk_index;
                std::vector<std::uint64_t> default_rows;
            };
            std::vector<column_write_t> write_columns;
            write_columns.reserve(attoids.size());
            for (std::size_t i = 0; i < attoids.size(); ++i) {
                auto column = std::find_if(tbl->columns.begin(), tbl->columns.end(), [&](const auto& c) {
                    return c.attoid == attoids[i];
                });
                if (column == tbl->columns.end()) {
                    co_return make_error(core::error_code_t::undefined_column,
                                         "table \"" + tbl->name.to_string() + "\" has no column of attoid " +
                                             std::to_string(static_cast<std::uint32_t>(attoids[i])));
                }
                if (std::find(defaults.omitted_columns.begin(), defaults.omitted_columns.end(), attoids[i]) !=
                    defaults.omitted_columns.end()) {
                    continue;
                }
                std::vector<std::uint64_t> rows;
                for (const auto& cells : defaults.default_cells) {
                    if (cells.attoid == attoids[i]) {
                        rows.insert(rows.end(), cells.rows.begin(), cells.rows.end());
                    }
                }
                std::sort(rows.begin(), rows.end());
                write_columns.push_back({column->remote, i, std::move(rows)});
            }
            std::uint64_t first_row = 0;
            {
                std::uint64_t brought = 0;
                for (const auto& chunk : data) {
                    brought += chunk.size();
                }
                auto& progress = inserts_[ctx.session];
                if (progress.transaction != ctx.txn.transaction_id || progress.command != ctx.txn.command_id ||
                    progress.table != table_oid) {
                    progress = insert_progress_t{ctx.txn.transaction_id, ctx.txn.command_id, table_oid, 0};
                }
                first_row = progress.next_row_offset;
                progress.next_row_offset += brought;
            }
            const auto all = remote_columns_of(*tbl);
            types.reserve(tbl->columns.size());
            for (const auto& column : tbl->columns) {
                types.push_back(named_column_type(column));
            }
            const auto name = generator_target(alias_.kind, *tbl);
            for (const auto& chunk : data) {
                if (chunk.size() == 0) {
                    continue;
                }
                const std::uint64_t chunk_first = first_row;
                const std::uint64_t end_row = chunk_first + chunk.size();
                std::vector<sql_gen::insert_column_t> chunk_columns;
                for (const auto& column : write_columns) {
                    std::uint64_t defaults_in_chunk = 0;
                    const std::uint64_t* previous = nullptr;
                    for (auto it = std::lower_bound(column.default_rows.begin(),
                                                    column.default_rows.end(),
                                                    chunk_first);
                         it != column.default_rows.end() && *it < end_row;
                         ++it) {
                        if (previous == nullptr || *it != *previous) {
                            ++defaults_in_chunk;
                            previous = &*it;
                        }
                    }
                    if (defaults_in_chunk == chunk.size()) {
                        continue;
                    }
                    chunk_columns.push_back({column.name, column.chunk_index, column.default_rows});
                }
                first_row = end_row;
                if (chunk_columns.empty()) {
                    co_return make_error(core::error_code_t::unimplemented_yet,
                                         "INSERT into remote table \"" + tbl->name.to_string() +
                                             "\" that writes no column (DEFAULT VALUES) is not supported");
                }
                auto sql = sql_gen::generate_insert_rows(alias_.kind,
                                                         name,
                                                         chunk_columns,
                                                         chunk,
                                                         resource_,
                                                         returning ? std::span<const std::string>{all}
                                                                   : std::span<const std::string>{},
                                                         sql_gen::insert_defaults_t{chunk_first});
                if (sql.has_error()) {
                    co_return sql.error();
                }
                statements.push_back(std::move(sql.value()));
            }
            if (capabilities_.transactions) {
                if (!statements.empty()) {
                    steps = before_statement(ctx.txn, ctx.session);
                    transaction = ctx.txn.transaction_id;
                }
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused;
            }
        }
        services::disk::write_receipt_t receipt{0,
                                                0,
                                                false,
                                                std::pmr::vector<components::vector::data_chunk_t>{resource_}};
        std::vector<components::vector::data_chunk_t> returned;
        for (auto& sql : statements) {
            if (returning) {
                auto rows = co_await read(transaction,
                                          ctx.session,
                                          std::nullopt,
                                          std::move(sql),
                                          {},
                                          types,
                                          backend_session_zone);
                if (rows.has_error()) {
                    co_return rows.error();
                }
                for (auto& page : rows.value()) {
                    receipt.count += page.size();
                    returned.push_back(std::move(page));
                }
                continue;
            }
            auto written = co_await write(transaction, ctx.session, std::move(sql), write_kind_t::insert);
            if (written.has_error()) {
                co_return written.error();
            }
            receipt.count += written.value().count;
            if (receipt.generated_id == 0) {
                receipt.generated_id = written.value().generated_id;
            }
        }
        receipt.returned = returned_rows(std::move(returned));
        co_return std::move(receipt);
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::update_receipt_t>>
    backend_actor_t::storage_update(execution_context_t,
                   oid_t table_oid,
                   std::pmr::vector<components::vector::vector_t>,
                   std::pmr::vector<components::vector::data_chunk_t>,
                   bool) {
        OTX_ZONE_N("backend_actor::storage_update");
        auto tbl = table(table_oid);
        co_return make_error(core::error_code_t::unimplemented_yet,
                             "UPDATE of remote table \"" +
                                 (tbl ? tbl->name.to_string()
                                      : std::to_string(static_cast<std::uint32_t>(table_oid))) +
                                 "\" runs only as one statement of its backend: OtterStax numbers no remote row");
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::write_receipt_t>>
    backend_actor_t::storage_delete_rows(execution_context_t, oid_t table_oid, components::table::row_id_batch_t, bool) {
        OTX_ZONE_N("backend_actor::storage_delete_rows");
        auto tbl = table(table_oid);
        co_return make_error(core::error_code_t::unimplemented_yet,
                             "DELETE of remote table \"" +
                                 (tbl ? tbl->name.to_string()
                                      : std::to_string(static_cast<std::uint32_t>(table_oid))) +
                                 "\" runs only as one statement of its backend: OtterStax numbers no remote row");
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
    backend_actor_t::create_storage_disk(execution_context_t ctx,
                        oid_t table_oid,
                        oid_t,
                        qualified_name_t name,
                        std::vector<components::table::column_definition_t> columns,
                        bool) {
        std::vector<step_t> steps;
        services::disk::host_rows_t rows{};
        registered_table_t tbl;
        std::optional<std::string> undo;
        {
            OTX_ZONE_N("backend_actor::create_storage_disk");
            if (!owns(name)) {
                co_return make_error(core::error_code_t::undefined_object,
                                     "connection \"" + name.connection.t + "\" has no backend in OtterStax");
            }
            const bool registration = ctx.session == registration_session_;
            tbl.oid = table_oid;
            tbl.name = name;
            std::optional<registered_table_t> staged;
            oid_t names_table = components::catalog::INVALID_OID;
            {
                std::lock_guard guard(tables_mutex_);
                names_table = names_table_;
                if (registration) {
                    auto it = staged_tables_.find(federation::fold_identifier(name.to_string()));
                    if (it != staged_tables_.end()) {
                        staged = std::move(it->second);
                        staged_tables_.erase(it);
                    }
                }
                tbl.container = staged ? staged->container : container_of(tables_, alias_.kind, name);
                tbl.remote = staged ? staged->remote : name.collection.t;
            }
            tbl.columns.reserve(columns.size());
            for (const auto& column : columns) {
                registered_column_t registered{column.attoid(), column.name(), column.type(), column.name()};
                if (staged) {
                    for (const auto& spelled : staged->columns) {
                        if (spelled.name == column.name()) {
                            registered.remote = spelled.remote;
                            registered.remote_type = spelled.remote_type;
                        }
                    }
                }
                tbl.columns.push_back(std::move(registered));
            }
            rows = names_insert(resource_, names_table, tbl, tbl.columns, true);
            if (!registration) {
                std::vector<sql_gen::remote_column_t> remote_columns;
                remote_columns.reserve(tbl.columns.size());
                for (const auto& column : tbl.columns) {
                    remote_columns.push_back(sql_gen::remote_column_t{column.remote, column.type});
                }
                auto sql = sql_gen::generate_create_table(alias_.kind,
                                                          generator_target(alias_.kind, tbl),
                                                          remote_columns,
                                                          resource_);
                if (sql.has_error()) {
                    co_return sql.error();
                }
                if (capabilities_.ddl_in_transaction) {
                    steps = before_statement(ctx.txn, ctx.session);
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), true});
                } else {
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), false});
                    auto drop = sql_gen::generate_drop_table(alias_.kind,
                                                             generator_target(alias_.kind, tbl),
                                                             resource_);
                    if (drop.has_error()) {
                        co_return drop.error();
                    }
                    undo = std::move(drop.value());
                }
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused;
            }
        }
        {
            OTX_ZONE_N("backend_actor::create_storage_disk::created");
            auto& state = participant(ctx.txn, ctx.session);
            state.created.push_back(table_oid);
            if (undo) {
                state.on_abort.push_back(std::move(*undo));
            }
            std::lock_guard guard(tables_mutex_);
            tables_[table_oid] = std::move(tbl);
        }
        co_return services::disk::ddl_reply_t{false, std::move(rows)};
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
    backend_actor_t::mark_storage_dropped_many(execution_context_t ctx,
                              std::pmr::vector<oid_t> table_oids,
                              std::pmr::vector<qualified_name_t>) {
        OTX_ZONE_N("backend_actor::mark_storage_dropped_many");
        const bool registration = ctx.session == registration_session_;
        for (auto oid : table_oids) {
            auto tbl = table(oid);
            if (!tbl) {
                continue;
            }
            auto& state = participant(ctx.txn, ctx.session);
            state.forget.push_back(oid);
            if (registration) {
                continue;
            }
            auto drop = sql_gen::generate_drop_table(alias_.kind, generator_target(alias_.kind, *tbl), resource_);
            if (drop.has_error()) {
                co_return drop.error();
            }
            state.at_prepare.push_back(std::move(drop.value()));
        }
        oid_t names_table = components::catalog::INVALID_OID;
        {
            std::lock_guard guard(tables_mutex_);
            names_table = names_table_;
        }
        co_return services::disk::ddl_reply_t{
            false,
            names_delete(resource_, names_table, federation::remote_names_layout::table_oid, table_oids)};
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
    backend_actor_t::add_storage_column(execution_context_t ctx, oid_t table_oid, components::table::column_definition_t column) {
        std::vector<step_t> steps;
        services::disk::host_rows_t rows{};
        registered_column_t added{column.attoid(), column.name(), column.type(), column.name()};
        std::optional<std::string> undo;
        {
            OTX_ZONE_N("backend_actor::add_storage_column");
            auto tbl = table(table_oid);
            if (!tbl) {
                co_return make_error(core::error_code_t::undefined_object,
                                     "the backend of OtterStax has no table of oid " +
                                         std::to_string(static_cast<std::uint32_t>(table_oid)));
            }
            const bool registration = ctx.session == registration_session_;
            added.added_by = ctx.txn.transaction_id;
            oid_t names_table = components::catalog::INVALID_OID;
            {
                std::lock_guard guard(tables_mutex_);
                names_table = names_table_;
                if (registration) {
                    auto it = staged_columns_.find({table_oid, column.name()});
                    if (it != staged_columns_.end()) {
                        added.remote = std::move(it->second.first);
                        added.remote_type = std::move(it->second.second);
                        staged_columns_.erase(it);
                    }
                }
            }
            rows = names_insert(resource_, names_table, *tbl, std::span<const registered_column_t>{&added, 1}, false);
            if (!registration) {
                const auto name = generator_target(alias_.kind, *tbl);
                auto sql = sql_gen::generate_add_column(alias_.kind,
                                                        name,
                                                        sql_gen::remote_column_t{added.remote, added.type},
                                                        resource_);
                if (sql.has_error()) {
                    co_return sql.error();
                }
                if (capabilities_.ddl_in_transaction) {
                    steps = before_statement(ctx.txn, ctx.session);
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), true});
                } else {
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), false});
                    auto drop = sql_gen::generate_drop_column(alias_.kind, name, added.remote, resource_);
                    if (drop.has_error()) {
                        co_return drop.error();
                    }
                    undo = std::move(drop.value());
                }
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused;
            }
        }
        {
            OTX_ZONE_N("backend_actor::add_storage_column::added");
            auto& state = participant(ctx.txn, ctx.session);
            if (undo) {
                state.on_abort.push_back(std::move(*undo));
            }
            std::lock_guard guard(tables_mutex_);
            if (auto found = tables_.find(table_oid); found != tables_.end()) {
                found->second.columns.push_back(std::move(added));
            }
        }
        co_return services::disk::ddl_reply_t{false, std::move(rows)};
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
    backend_actor_t::stamp_column_dropped(execution_context_t ctx, oid_t table_oid, oid_t attoid) {
        OTX_ZONE_N("backend_actor::stamp_column_dropped");
        auto tbl = table(table_oid);
        if (!tbl) {
            co_return make_error(core::error_code_t::undefined_object,
                                 "the backend of OtterStax has no table of oid " +
                                     std::to_string(static_cast<std::uint32_t>(table_oid)));
        }
        auto column = std::find_if(tbl->columns.begin(), tbl->columns.end(), [attoid](const auto& c) {
            return c.attoid == attoid;
        });
        if (column != tbl->columns.end()) {
            {
                std::lock_guard guard(tables_mutex_);
                for (auto& kept : tables_[table_oid].columns) {
                    if (kept.attoid == attoid) {
                        kept.dropped_by = ctx.txn.transaction_id;
                    }
                }
            }
            if (ctx.session != registration_session_) {
                auto drop = sql_gen::generate_drop_column(alias_.kind,
                                                          generator_target(alias_.kind, *tbl),
                                                          column->remote,
                                                          resource_);
                if (drop.has_error()) {
                    co_return drop.error();
                }
                participant(ctx.txn, ctx.session).at_prepare.push_back(std::move(drop.value()));
            } else {
                std::ignore = participant(ctx.txn, ctx.session);
            }
        }
        oid_t names_table = components::catalog::INVALID_OID;
        {
            std::lock_guard guard(tables_mutex_);
            names_table = names_table_;
        }
        const oid_t keys[] = {attoid};
        co_return services::disk::ddl_reply_t{
            false,
            names_delete(resource_, names_table, federation::remote_names_layout::attoid, keys)};
    }

    backend_actor_t::unique_future<core::error_t> backend_actor_t::storage_prepare(execution_context_t ctx, std::pmr::set<oid_t>) {
        std::vector<step_t> steps;
        bool commits = false;
        bool irrevocable = false;
        {
            OTX_ZONE_N("backend_actor::storage_prepare");
            auto found = transactions_.find(ctx.txn.transaction_id);
            if (found == transactions_.end()) {
                co_return core::error_t::no_error();
            }
            auto& state = found->second;
            if (state.closed) {
                co_return make_error(core::error_code_t::connection_closed, "the connection is closed");
            }
            for (auto& sql : state.at_prepare) {
                if (capabilities_.transactions) {
                    if (!state.began) {
                        state.began = true;
                        state.pinned = true;
                        steps.push_back(step_t{transaction_step_t::begin, {}, {}, true});
                    }
                }
                steps.push_back(step_t{std::nullopt, {}, std::move(sql), capabilities_.transactions});
            }
            state.at_prepare.clear();
            commits = state.began;
            irrevocable = !steps.empty() || commits;
            if (commits) {
                steps.push_back(step_t{transaction_step_t::commit, {}, {}, true});
            }
            state.preparing = !steps.empty();
        }
        if (!steps.empty()) {
            auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
            if (auto found = transactions_.find(ctx.txn.transaction_id); found != transactions_.end()) {
                found->second.preparing = false;
            }
            if (refused.contains_error()) {
                co_return refused;
            }
        }
        {
            OTX_ZONE_N("backend_actor::storage_prepare::committed");
            if (auto found = transactions_.find(ctx.txn.transaction_id); found != transactions_.end()) {
                auto& state = found->second;
                state.began = false;
                if (commits) {
                    state.pinned = false;
                }
                state.savepoints.clear();
                // on_abort stays: the engine may still abort what it prepared, and a CREATE can be undone.
                state.prepared = true;
                state.committed = irrevocable;
            }
        }
        co_return core::error_t::no_error();
    }

    backend_actor_t::unique_future<void> backend_actor_t::storage_release_prepared(execution_context_t ctx, std::pmr::set<oid_t>) {
        std::vector<step_t> steps;
        {
            OTX_ZONE_N("backend_actor::storage_release_prepared");
            auto found = transactions_.find(ctx.txn.transaction_id);
            if (found == transactions_.end()) {
                co_return;
            }
            auto& state = found->second;
            if (state.closed) {
                transactions_.erase(found);
                co_return;
            }
            end_tables(ctx.txn.transaction_id, state.prepared);
            if (state.prepared) {
                if (state.pinned) {
                    steps.push_back(step_t{transaction_step_t::unpin, {}, {}, true});
                }
            } else {
                steps = rollback_steps(state);
            }
            transactions_.erase(found);
        }
        std::ignore = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
        co_return;
    }

    backend_actor_t::unique_future<core::error_t> backend_actor_t::abort_transaction(execution_context_t ctx,
                                                   components::table::revert_from_t from,
                                                   std::pmr::set<oid_t>) {
        std::vector<step_t> steps;
        bool committed = false;
        {
            OTX_ZONE_N("backend_actor::abort_transaction");
            auto found = transactions_.find(ctx.txn.transaction_id);
            if (found == transactions_.end()) {
                co_return core::error_t::no_error();
            }
            auto& state = found->second;
            const bool whole = from.covers(0, state.first_command);
            if (state.closed) {
                if (whole) {
                    transactions_.erase(found);
                }
                co_return core::error_t::no_error();
            }
            if (whole) {
                committed = state.committed;
                end_tables(ctx.txn.transaction_id, false);
                steps = rollback_steps(state);
                transactions_.erase(found);
            } else {
                auto oldest = std::find_if(state.savepoints.begin(),
                                           state.savepoints.end(),
                                           [&from](const savepoint_t& s) {
                                               return from.covers(s.sub_id, s.command_id);
                                           });
                if (state.began && oldest != state.savepoints.end()) {
                    steps.push_back(
                        step_t{transaction_step_t::rollback_to_savepoint, savepoint_name(oldest->sub_id), {}, true});
                    state.savepoints.erase(std::next(oldest), state.savepoints.end());
                } else if (state.began && from.command_id != 0) {
                    co_return make_error(core::error_code_t::unimplemented_yet,
                                         "connection \"" + alias_.name +
                                             "\" cannot undo one statement of a transaction block: it is undone "
                                             "with the transaction");
                }
            }
        }
        auto undone = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
        if (committed && !undone.contains_error()) {
            co_return make_error(core::error_code_t::transaction_finalized,
                                 "connection \"" + alias_.name +
                                     "\" already committed its part of the transaction: the backend keeps it");
        }
        co_return undone;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<std::pmr::vector<services::disk::block_take_t>>>
    backend_actor_t::storage_offer(execution_context_t ctx,
                  components::logical_plan::detached_block_t block,
                  components::vector::storage_parameters parameters) {
        const bool explains = explaining_.contains(ctx.session);
        std::vector<whole_read_t> whole_reads;
        std::size_t first_scan = 0;
        auto takes = [&] {
            OTX_ZONE_N("backend_actor::storage_offer");
            offer_state_t offer_state{resource_,
                                      &alias_,
                                      folded_name_,
                                      capabilities_,
                                      &blocks_,
                                      &takes_,
                                      &next_block_id_,
                                      &next_take_id_,
                                      [this](oid_t oid) { return table(oid); }};
            auto taken = offer_block(ctx,
                                     std::make_unique<components::logical_plan::detached_block_t>(std::move(block)),
                                     parameters,
                                     explains ? &whole_reads : nullptr,
                                     offer_state);
            if (explains && !taken.has_error()) {
                auto& scans = explaining_[ctx.session];
                first_scan = scans.size();
                const auto label = alias_.name + " (" + std::string{dialect_kind_name(alias_.kind)} + ")";
                for (const auto& rd : whole_reads) {
                    scans.push_back({rd.relation, label, {}});
                }
            }
            return taken;
        }();
        if (!explains || takes.has_error()) {
            co_return std::move(takes);
        }
        core::error_t refused = core::error_t::no_error();
        for (auto& take : takes.value()) {
            std::string sql;
            std::string expected;
            bool is_write = false;
            {
                OTX_ZONE_N("backend_actor::storage_offer::take");
                const auto& taken = takes_.at(std::string{take.request});
                is_write = taken.write;
                auto types = taken.types;
                if (is_write && node_returns_rows(*taken.node)) {
                    if (const auto tbl = table(taken.node->table_oid())) {
                        for (const auto& column : visible_columns(*tbl, ctx.txn.transaction_id)) {
                            types.push_back(named_column_type(column));
                        }
                    }
                }
                if (!is_write || !types.empty()) {
                    expected = otterstax::explain::columns_text(types);
                } else if (!capabilities_.explain_mutations) {
                    expected = std::string{otterstax::explain::uncounted_mutation};
                } else {
                    expected = "the number of rows changed";
                }
                auto generated = take_sql(resource_,
                                          alias_.kind,
                                          taken,
                                          blocks_,
                                          [this](oid_t oid) { return table(oid); },
                                          &parameters,
                                          false,
                                          node_returns_rows(*taken.node),
                                          clock_of(ctx));
                if (generated.has_error()) {
                    refused = generated.error();
                    break;
                }
                sql = std::move(generated.value());
            }
            auto lines = co_await explain_statement(ctx, std::move(sql), std::move(expected), is_write);
            if (lines.has_error()) {
                refused = lines.error();
                break;
            }
            take.explain.clear();
            const auto target = alias_.name + " (" + std::string{dialect_kind_name(alias_.kind)} + ")";
            take.explain.emplace_back((std::string{otterstax::explain::pushed_prefix} + target).c_str());
            for (const auto& line : lines.value()) {
                take.explain.emplace_back(line.c_str());
            }
        }
        for (std::size_t i = 0; i < whole_reads.size() && !refused.contains_error(); ++i) {
            auto& rd = whole_reads[i];
            auto lines = co_await explain_statement(ctx,
                                                    std::move(rd.sql),
                                                    otterstax::explain::columns_text(rd.types),
                                                    false);
            if (lines.has_error()) {
                refused = lines.error();
                break;
            }
            if (auto found = explaining_.find(ctx.session); found != explaining_.end()) {
                found->second[first_scan + i].lines = std::move(lines.value());
            }
        }
        if (refused.contains_error()) {
            OTX_ZONE_N("backend_actor::storage_offer::refused");
            report_failure(statement_of(ctx.txn), refused);
            if (!takes.value().empty()) {
                forget_block(takes_.at(std::string{takes.value().front().request}).block);
            }
            co_return refused;
        }
        co_return std::move(takes);
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
    backend_actor_t::storage_run_block(execution_context_t ctx,
                      std::pmr::string request,
                      std::uint64_t cursor_id,
                      components::vector::storage_parameters parameters) {
        const auto statement = statement_of(ctx.txn);
        {
            OTX_ZONE_N("backend_actor::storage_run_block");
            if (cursor_id != 0) {
                if (is_stream_cursor(cursor_id)) {
                    auto page = co_await next_page_async(cursor_id);
                    if (page.has_error()) {
                        report_failure(statement, page.error());
                    }
                    co_return page;
                }
                co_return next_page(cursor_id);
            }
            if (auto failed = failure_of(statement); failed.contains_error()) {
                co_return failed;
            }
        }
        auto page = co_await open_block(std::move(ctx), std::move(request), std::move(parameters));
        if (page.has_error()) {
            report_failure(statement, page.error());
        }
        co_return page;
    }

    backend_actor_t::unique_future<void> backend_actor_t::storage_close_block(execution_context_t, std::uint64_t cursor_id) {
        OTX_ZONE_N("backend_actor::storage_close_block");
        close_cursor(cursor_id);
        co_return;
    }

    backend_actor_t::unique_future<void> backend_actor_t::storage_release_block(execution_context_t, std::pmr::string request) {
        OTX_ZONE_N("backend_actor::storage_release_block");
        auto found = takes_.find(std::string{request});
        if (found != takes_.end()) {
            const auto block = found->second.block;
            takes_.erase(found);
            if (std::none_of(takes_.begin(), takes_.end(), [block](const auto& take) {
                    return take.second.block == block;
                })) {
                blocks_.erase(block);
            }
        }
        co_return;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::write_receipt_t>>
    backend_actor_t::storage_run_write(execution_context_t ctx,
                      std::pmr::string request,
                      components::vector::storage_parameters parameters,
                      bool returning) {
        std::optional<std::uint64_t> transaction;
        std::vector<step_t> steps;
        std::string sql;
        write_kind_t kind = write_kind_t::update;
        qualified_name_t target;
        std::vector<components::types::complex_logical_type> types;
        sql_gen::statement_needs_t needs;
        {
            OTX_ZONE_N("backend_actor::storage_run_write");
            auto found = takes_.find(std::string{request});
            if (found == takes_.end() || !found->second.write) {
                co_return make_error(core::error_code_t::internal_error,
                                     "the backend of OtterStax has no write take \"" + std::string{request} + "\"");
            }
            const auto& take = found->second;
            if (auto refused = refused_write(ctx, returning); refused.contains_error()) {
                co_return refused;
            }
            kind = take.node->type() == components::logical_plan::node_type::delete_t ? write_kind_t::delete_
                                                                                      : write_kind_t::update;
            auto generated = take_sql(resource_,
                                      alias_.kind,
                                      take,
                                      blocks_,
                                      [this](oid_t oid) { return table(oid); },
                                      &parameters,
                                      false,
                                      returning,
                                      clock_of(ctx),
                                      &needs);
            if (generated.has_error()) {
                co_return generated.error();
            }
            sql = std::move(generated.value());
            if (const auto tbl = table(take.node->table_oid())) {
                target = generator_target(alias_.kind, *tbl);
                if (returning) {
                    for (const auto& column : visible_columns(*tbl, ctx.txn.transaction_id)) {
                        types.push_back(named_column_type(column));
                    }
                }
            }
            if (capabilities_.transactions) {
                steps = before_statement(ctx.txn, ctx.session);
                transaction = ctx.txn.transaction_id;
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused;
            }
        }
        services::disk::write_receipt_t receipt{0,
                                                0,
                                                false,
                                                std::pmr::vector<components::vector::data_chunk_t>{resource_}};
        if (returning) {
            auto rows = co_await read(transaction,
                                      ctx.session,
                                      std::nullopt,
                                      std::move(sql),
                                      {},
                                      types,
                                      backend_session_zone);
            if (rows.has_error()) {
                co_return rows.error();
            }
            for (const auto& page : rows.value()) {
                receipt.count += page.size();
            }
            receipt.returned = returned_rows(std::move(rows.value()));
            co_return std::move(receipt);
        }
        auto written = co_await write(transaction,
                                      ctx.session,
                                      std::move(sql),
                                      kind,
                                      needs.strict_store,
                                      std::move(target));
        if (written.has_error()) {
            co_return written.error();
        }
        receipt.count = written.value().count;
        co_return std::move(receipt);
    }

    // ---- host messages (positional order after storage_contract) ----

    backend_actor_t::unique_future<core::result_wrapper_t<federation::discovered_tables_t>> backend_actor_t::discover(qualified_name_t scope) {
        auto slot = co_await acquire_slot(std::nullopt, registration_session_, false, std::nullopt);
        if (slot.has_error()) {
            co_return slot.error();
        }
        auto future = backend_pool_.discover_on_slot(slot.value(), this, std::move(scope));
        auto reply = co_await std::move(future);
        backend_pool_.release(slot.value(), false);
        {
            OTX_ZONE_N("backend_actor::discover");
            backend_pool_.bump_metadata();
        }
        if (reply.has_error()) {
            co_return backend_pool_.alias_error(alias_.name, reply.error());
        }
        co_return std::move(reply);
    }

    backend_actor_t::unique_future<void> backend_actor_t::end_session(session_id_t session) {
        std::vector<std::pair<std::uint64_t, std::vector<step_t>>> ends;
        {
            OTX_ZONE_N("backend_actor::end_session");
            backend_pool_.cancel_waiters(this, session);
            cancel_session_cursors(session);
            inserts_.erase(session);
            explaining_.erase(session);
            for (auto& [transaction, state] : transactions_) {
                if (state.session != session || state.closed || state.preparing || state.prepared) {
                    continue;
                }
                end_tables(transaction, false);
                ends.emplace_back(transaction, rollback_steps(state));
                state = participant_t{};
                state.session = session;
                state.closed = true;
            }
        }
        for (auto& [transaction, steps] : ends) {
            std::ignore = co_await run_steps(transaction, session, std::move(steps));
        }
        co_return;
    }

    backend_actor_t::unique_future<void> backend_actor_t::fail_statement(std::uint64_t transaction_id, std::uint64_t command_id, core::error_t why) {
        OTX_ZONE_N("backend_actor::fail_statement");
        std::ignore = stop_statement(statement_key_t{transaction_id, command_id}, why);
        co_return;
    }

    backend_actor_t::unique_future<void> backend_actor_t::begin_explain(session_id_t session) {
        OTX_ZONE_N("backend_actor::begin_explain");
        explaining_[session].clear();
        co_return;
    }

    backend_actor_t::unique_future<std::vector<otterstax::explain::scan_t>> backend_actor_t::end_explain(session_id_t session) {
        OTX_ZONE_N("backend_actor::end_explain");
        std::vector<otterstax::explain::scan_t> scans;
        if (auto found = explaining_.find(session); found != explaining_.end()) {
            scans = std::move(found->second);
            explaining_.erase(found);
        }
        co_return scans;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<otterstax::explain::scan_t>>
    backend_actor_t::explain_insert(std::string relation, otterstax::explain::insert_t insert) {
        OTX_ZONE_N("backend_actor::explain_insert");
        std::optional<registered_table_t> tbl;
        {
            std::lock_guard guard(tables_mutex_);
            const auto target = federation::fold_identifier(relation);
            for (const auto& [oid, registered] : tables_) {
                if (federation::fold_identifier(registered.name.to_string()) == target) {
                    tbl = registered;
                    break;
                }
            }
        }
        if (!tbl) {
            co_return make_error(core::error_code_t::undefined_object,
                                 "the backend of OtterStax has no table \"" + relation + "\"");
        }
        co_return build_explain_insert(resource_,
                                       alias_,
                                       capabilities_.max_rows_per_write,
                                       *tbl,
                                       std::move(relation),
                                       insert);
    }


    actor_zeta::behavior_t backend_actor_t::behavior(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_fetch_next_batch>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_fetch_next_batch, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_close_cursor>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_close_cursor, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_total_rows>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_total_rows, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_append>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_append, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_update>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_update, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_delete_rows>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_delete_rows, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::create_storage_disk>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::create_storage_disk, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::mark_storage_dropped_many>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::mark_storage_dropped_many, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::add_storage_column>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::add_storage_column, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::stamp_column_dropped>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::stamp_column_dropped, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_prepare>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_prepare, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_release_prepared>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_release_prepared, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::abort_transaction>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::abort_transaction, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_offer>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_offer, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_run_block>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_run_block, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_close_block>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_close_block, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_release_block>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_release_block, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::storage_run_write>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::storage_run_write, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::discover>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::discover, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::end_session>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::end_session, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::fail_statement>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::fail_statement, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::begin_explain>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::begin_explain, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::end_explain>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::end_explain, msg);
                break;
            case actor_zeta::msg_id<backend_actor_t, &backend_actor_t::explain_insert>:
                co_await actor_zeta::dispatch(this, &backend_actor_t::explain_insert, msg);
                break;
            default:
                break;
        }
    }

    std::pair<bool, actor_zeta::detail::enqueue_result>
    backend_actor_t::enqueue_impl(actor_zeta::mailbox::message_ptr msg) {
        {
            std::lock_guard guard(mutex_);
            inbox_.push_back(msg.release());
            poked_ = true;
        }
        cv_.notify_one();
        return {false, actor_zeta::detail::enqueue_result::success};
    }

    core::error_t backend_actor_t::make_error(core::error_code_t code, const std::string& what) const {
        return core::error_t{code, std::pmr::string{what, resource_}};
    }

    bool backend_actor_t::owns(const qualified_name_t& name) const {
        return federation::fold_identifier(name.connection.t) == folded_name_;
    }

    void backend_actor_t::loop_body() {
        while (running_.load(std::memory_order_acquire)) {
            // Query pool state before actor mutex_ to preserve lock order (pool -> actor).
            const bool has_idle_excess = backend_pool_.has_idle_excess();
            const auto idle_timeout = backend_pool_.idle_timeout();
            std::deque<actor_zeta::mailbox::message*> arrived;
            {
                std::unique_lock lock(mutex_);
                auto woken = [this] { return poked_ || !running_.load(std::memory_order_acquire); };
                if (in_flight_.empty() && reads_.empty() && streams_.empty() && closing_cursors_.empty() &&
                    !has_idle_excess) {
                    cv_.wait(lock, woken);
                } else {
                    auto wait_bound = std::chrono::duration_cast<std::chrono::milliseconds>(k_safety_interval);
                    if (idle_timeout.count() > 0 && idle_timeout < wait_bound) {
                        wait_bound = std::max(idle_timeout, std::chrono::milliseconds{10});
                    }
                    cv_.wait_for(lock, wait_bound, woken);
                }
                loop_passes_.fetch_add(1, std::memory_order_relaxed);
                poked_ = false;
                arrived.swap(inbox_);
            }
            if (!running_.load(std::memory_order_acquire)) {
                for (auto* raw : arrived) {
                    actor_zeta::mailbox::message_ptr drained{raw};
                }
                return;
            }
            const auto now = std::chrono::steady_clock::now();
            backend_pool_.expire_waiters(now);
            backend_pool_.reap_idle(now);
            // Keep message alive in its list node: coroutine holds raw pointer across suspensions.
            for (auto* raw : arrived) {
                in_flight_.emplace_back();
                in_flight_.back().msg = actor_zeta::mailbox::message_ptr{raw};
                in_flight_.back().behavior = behavior(in_flight_.back().msg.get());
            }
            bool progress = true;
            while (progress) {
                progress = settle_reads();
                if (settle_streams()) {
                    progress = true;
                }
                if (pump_streams()) {
                    progress = true;
                }
                reap_closed_cursors();
                for (auto& entry : in_flight_) {
                    if (entry.behavior.is_awaited_ready()) {
                        if (auto continuation = entry.behavior.take_awaited_continuation()) {
                            continuation.resume();
                            progress = true;
                            break;
                        }
                    }
                }
                in_flight_.remove_if([](const in_flight_t& entry) { return entry.behavior.done(); });
            }
        }
    }

    backend_actor_t::participant_t& backend_actor_t::participant(const components::table::transaction_data& txn, const session_id_t& session) {
        auto [found, inserted] = transactions_.try_emplace(txn.transaction_id);
        if (inserted) {
            found->second.session = session;
            found->second.first_command = txn.command_id;
        }
        return found->second;
    }

    std::optional<std::uint64_t> backend_actor_t::pin_of(const components::table::transaction_data& txn,
                                        const session_id_t& session) {
        if (!capabilities_.transactions) {
            return std::nullopt;
        }
        auto found = transactions_.find(txn.transaction_id);
        const bool is_pinned = found != transactions_.end() && found->second.pinned;
        if (!in_block(txn) && !is_pinned) {
            return std::nullopt;
        }
        participant(txn, session).pinned = true;
        return txn.transaction_id;
    }

    std::vector<backend_actor_t::step_t> backend_actor_t::before_statement(const components::table::transaction_data& txn,
                                         const session_id_t& session) {
        std::vector<step_t> steps;
        if (!capabilities_.transactions) {
            return steps;
        }
        auto& state = participant(txn, session);
        state.pinned = true;
        if (!state.began) {
            state.began = true;
            steps.push_back(step_t{transaction_step_t::begin, {}, {}, true});
        }
        const auto level = txn.sub_id;
        if (level > 0 && std::none_of(state.savepoints.begin(),
                                      state.savepoints.end(),
                                      [level](const savepoint_t& s) { return s.sub_id == level; })) {
            state.savepoints.push_back(savepoint_t{level, txn.command_id});
            steps.push_back(step_t{transaction_step_t::savepoint, savepoint_name(level), {}, true});
        }
        return steps;
    }

    std::vector<backend_actor_t::step_t> backend_actor_t::rollback_steps(participant_t& state) {
        std::vector<step_t> steps;
        if (state.began) {
            steps.push_back(step_t{transaction_step_t::rollback, {}, {}, true});
        } else if (state.pinned) {
            steps.push_back(step_t{transaction_step_t::unpin, {}, {}, true});
        }
        for (auto it = state.on_abort.rbegin(); it != state.on_abort.rend(); ++it) {
            steps.push_back(step_t{std::nullopt, {}, std::move(*it), false});
        }
        state.on_abort.clear();
        return steps;
    }

    void backend_actor_t::end_tables(std::uint64_t transaction, bool committed) {
        std::vector<oid_t> forget;
        std::vector<oid_t> created;
        if (auto found = transactions_.find(transaction); found != transactions_.end()) {
            forget = found->second.forget;
            created = found->second.created;
        }
        std::lock_guard guard(tables_mutex_);
        for (auto& [oid, tbl] : tables_) {
            auto& columns = tbl.columns;
            columns.erase(std::remove_if(columns.begin(),
                                         columns.end(),
                                         [&](const registered_column_t& c) {
                                             const auto& gone = committed ? c.dropped_by : c.added_by;
                                             return gone && *gone == transaction;
                                         }),
                          columns.end());
            for (auto& column : columns) {
                if (column.added_by == transaction) {
                    column.added_by.reset();
                }
                if (column.dropped_by == transaction) {
                    column.dropped_by.reset();
                }
            }
        }
        for (auto oid : committed ? forget : created) {
            tables_.erase(oid);
        }
    }

    std::optional<statement_key_t>
    backend_actor_t::statement_of(const components::table::transaction_data& txn) noexcept {
        if (txn.transaction_id == 0) {
            return std::nullopt;
        }
        return statement_key_t{txn.transaction_id, txn.command_id};
    }

    core::error_t backend_actor_t::failure_of(const std::optional<statement_key_t>& statement) const {
        if (statement) {
            if (auto found = failed_.find(*statement); found != failed_.end()) {
                return core::error_on(resource_, found->second.why);
            }
        }
        return core::error_t::no_error();
    }

    bool backend_actor_t::stop_statement(const statement_key_t& statement, const core::error_t& why) {
        const auto now = std::chrono::steady_clock::now();
        std::erase_if(failed_, [now](const auto& entry) { return now - entry.second.at > k_failure_kept; });
        if (!failed_.try_emplace(statement, failed_statement_t{core::error_on(resource_, why), now}).second) {
            return false;
        }
        backend_pool_.cancel_statement(this, statement, why);
        for (auto& rd : reads_) {
            if (!rd.answered && rd.statement == statement) {
                rd.answered = true;
                rd.promise.set_value(core::error_on(resource_, why));
            }
        }
        for (auto it = cursors_.begin(); it != cursors_.end();) {
            if (it->second.window && it->second.statement == statement) {
                it->second.window->cancel();
                auto pending = std::move(it->second.pending);
                it->second.pending.reset();
                it = retire_cursor(it);
                if (pending) {
                    pending->set_value(core::error_on(resource_, why));
                }
                continue;
            }
            ++it;
        }
        return true;
    }

    void backend_actor_t::report_failure(const std::optional<statement_key_t>& statement, const core::error_t& why) {
        if (!statement || !stop_statement(*statement, why)) {
            return;
        }
        std::lock_guard guard(peers_mutex_);
        for (auto* peer : peers_) {
            if (peer != this) {
                std::ignore = peer->send_fail_statement(statement->transaction,
                                                        statement->command,
                                                        core::error_on(peer->resource(), why));
            }
        }
    }

    bool backend_actor_t::settle_reads() {
        bool settled = false;
        for (auto it = reads_.begin(); it != reads_.end();) {
            if (!it->rows.is_ready()) {
                ++it;
                continue;
            }
            settled = true;
            if (!it->answered) {
                rows_answer_t answer =
                    it->rows.failed()
                        ? rows_answer_t{make_error(core::error_code_t::io_error,
                                                   "connection \"" + alias_.name + "\" dropped a read")}
                        : std::move(it->rows).take_ready();
                if (answer.has_error() && !it->rows.failed()) {
                    answer = rows_answer_t{backend_pool_.alias_error(alias_.name, answer.error())};
                }
                // Report before releasing the slot so the next waiter sees the failed statement.
                if (answer.has_error()) {
                    report_failure(it->statement, answer.error());
                }
                if (!it->answered) {
                    it->promise.set_value(std::move(answer));
                }
            }
            const auto slot = it->slot;
            it = reads_.erase(it);
            backend_pool_.release(slot, false);
        }
        return settled;
    }

    bool backend_actor_t::settle_streams() {
        bool settled = false;
        for (auto it = streams_.begin(); it != streams_.end();) {
            if (!it->done.is_ready()) {
                ++it;
                continue;
            }
            settled = true;
            if (it->window != nullptr) {
                if (it->done.failed()) {
                    it->window->finish_error(make_error(core::error_code_t::io_error, "dropped a stream"));
                }
                // Idempotent safety net so closing_cursors_ can reap even if the producer threw.
                it->window->mark_producer_done();
            }
            const auto slot = it->slot;
            it = streams_.erase(it);
            // Early release: producer finished I/O while consumer may still drain <= K buffered pages.
            backend_pool_.release(slot, false);
        }
        return settled;
    }

    bool backend_actor_t::pump_streams() {
        bool woke = false;
        for (auto it = cursors_.begin(); it != cursors_.end();) {
            if (!it->second.pending) {
                ++it;
                continue;
            }
            auto popped = try_pop_stream_batch(it->first, it->second);
            if (!popped.batch) {
                ++it;
                continue;
            }
            auto promise = std::move(*it->second.pending);
            it->second.pending.reset();
            if (popped.finished) {
                it = retire_cursor(it);
            } else {
                ++it;
            }
            promise.set_value(std::move(*popped.batch));
            woke = true;
        }
        return woke;
    }

    void backend_actor_t::reap_closed_cursors() {
        std::erase_if(closing_cursors_, [this](const std::unique_ptr<stream_window_t>& window) {
            if (!window->is_producer_done()) {
                return false;
            }
            auto* ptr = window.get();
            const bool in_streams = std::any_of(streams_.begin(), streams_.end(), [ptr](const running_stream_t& s) {
                return s.window == ptr;
            });
            if (in_streams) {
                return false;
            }
            backend_pool_.unregister_stream_window(ptr);
            return true;
        });
    }

    void backend_actor_t::cancel_session_cursors(const session_id_t& session) {
        for (auto it = cursors_.begin(); it != cursors_.end();) {
            if (it->second.window && it->second.session == session) {
                it->second.window->cancel();
                auto pending = std::move(it->second.pending);
                it->second.pending.reset();
                it = retire_cursor(it);
                if (pending) {
                    pending->set_value(make_error(core::error_code_t::connection_closed, "the connection is closed"));
                }
                continue;
            }
            ++it;
        }
    }

    bool backend_actor_t::is_stream_cursor(std::uint64_t cursor_id) const {
        auto found = cursors_.find(cursor_id);
        return found != cursors_.end() && found->second.window != nullptr;
    }

    services::disk::fetch_batch_t
    backend_actor_t::empty_batch(std::uint64_t cursor_id, const std::vector<components::types::complex_logical_type>& types) const {
        std::pmr::vector<components::types::complex_logical_type> pmr_types{types.begin(), types.end(), resource_};
        auto empty = std::make_unique<components::vector::data_chunk_t>(resource_, pmr_types, 1);
        empty->set_cardinality(0);
        return services::disk::fetch_batch_t{std::move(empty), cursor_id};
    }

    backend_actor_t::stream_pop_t backend_actor_t::try_pop_stream_batch(std::uint64_t cursor_id, cursor_t& cursor) {
        std::pmr::vector<components::types::complex_logical_type> empty_types{resource_};
        components::vector::data_chunk_t chunk(resource_, empty_types, 0);
        core::error_t err = core::error_t::no_error();
        for (;;) {
            switch (cursor.window->try_pop(chunk, err)) {
                case pop_status_t::page:
                    if (chunk.size() == 0) {
                        continue;
                    }
                    return stream_pop_t{
                        services::disk::fetch_batch_t{
                            std::make_unique<components::vector::data_chunk_t>(std::move(chunk)),
                            cursor_id},
                        false};
                case pop_status_t::error:
                    return stream_pop_t{backend_pool_.alias_error(alias_.name, std::move(err)), true};
                case pop_status_t::eof:
                    return stream_pop_t{empty_batch(cursor_id, cursor.types), true};
                case pop_status_t::empty_wait:
                    return stream_pop_t{std::nullopt, false};
            }
        }
    }

    std::map<std::uint64_t, backend_actor_t::cursor_t>::iterator
    backend_actor_t::retire_cursor(std::map<std::uint64_t, cursor_t>::iterator it) {
        if (it->second.window) {
            auto* ptr = it->second.window.get();
            const bool still_active =
                !it->second.window->is_producer_done() ||
                std::any_of(streams_.begin(), streams_.end(), [ptr](const running_stream_t& s) {
                    return s.window == ptr;
                });
            if (still_active) {
                closing_cursors_.push_back(std::move(it->second.window));
            } else {
                backend_pool_.unregister_stream_window(ptr);
            }
        }
        return cursors_.erase(it);
    }

    void backend_actor_t::close_cursor(std::uint64_t cursor_id) {
        auto found = cursors_.find(cursor_id);
        if (found == cursors_.end()) {
            return;
        }
        if (found->second.window) {
            found->second.window->cancel();
        }
        if (found->second.pending) {
            auto pending = std::move(*found->second.pending);
            found->second.pending.reset();
            auto empty = empty_batch(cursor_id, found->second.types);
            std::ignore = retire_cursor(found);
            pending.set_value(std::move(empty));
            return;
        }
        std::ignore = retire_cursor(found);
    }

    backend_actor_t::unique_future<backend_actor_t::fetch_answer_t>
    backend_actor_t::next_page_async(std::uint64_t cursor_id) {
        actor_zeta::promise<fetch_answer_t> promise(resource_);
        auto future = promise.get_future();
        auto found = cursors_.find(cursor_id);
        if (found == cursors_.end()) {
            promise.set_value(make_error(core::error_code_t::invalid_parameter,
                                         "the backend of OtterStax has no cursor " + std::to_string(cursor_id)));
            return future;
        }
        if (!found->second.window) {
            promise.set_value(next_page(cursor_id));
            return future;
        }
        auto popped = try_pop_stream_batch(cursor_id, found->second);
        if (popped.batch) {
            if (popped.finished) {
                std::ignore = retire_cursor(found);
            }
            promise.set_value(std::move(*popped.batch));
            return future;
        }
        found->second.pending.emplace(std::move(promise));
        return future;
    }

    backend_actor_t::unique_future<backend_actor_t::fetch_answer_t>
    backend_actor_t::open_stream_cursor(std::optional<std::uint64_t> transaction,
                                        session_id_t session,
                                        std::optional<statement_key_t> statement,
                                        std::string sql,
                                        std::vector<std::optional<std::string>> declared,
                                        std::vector<components::types::complex_logical_type> types,
                                        core::date::time_zone_t timezone,
                                        bool as_answered) {
        auto slot = co_await acquire_slot(transaction, session, false, statement);
        if (slot.has_error()) {
            co_return slot.error();
        }
        if (auto failed = failure_of(statement); failed.contains_error()) {
            backend_pool_.release(slot.value(), false);
            co_return failed;
        }
        const auto id = next_cursor_id_++;
        auto window = std::make_unique<stream_window_t>(backend_pool_.window_size(), this);
        auto* raw_window = window.get();
        auto dispatch_types = types;
        cursors_.emplace(id,
                         cursor_t{.pages = {},
                                  .index = 0,
                                  .types = std::move(types),
                                  .window = std::move(window),
                                  .statement = statement,
                                  .session = session,
                                  .pending = std::nullopt});
        backend_pool_.register_stream_window(raw_window);
        auto sent = backend_pool_.stream_read_on_slot(slot.value(),
                                                           this,
                                                    std::move(sql),
                                                    std::move(declared),
                                                    std::move(dispatch_types),
                                                    timezone,
                                                    as_answered,
                                                    backend_pool_.metadata(),
                                                    raw_window);
        streams_.push_back(running_stream_t{slot.value(), raw_window, std::move(sent)});
        co_return co_await next_page_async(id);
    }

    backend_actor_t::unique_future<core::result_wrapper_t<slot_id_t>>
    backend_actor_t::acquire_slot(std::optional<std::uint64_t> transaction,
                                  const session_id_t& session,
                                  bool ending,
                                  std::optional<statement_key_t> statement) {
        if (auto failed = failure_of(statement); failed.contains_error()) {
            actor_zeta::promise<core::result_wrapper_t<slot_id_t>> promise(resource_);
            auto future = promise.get_future();
            promise.set_value(std::move(failed));
            return future;
        }
        if (transaction && !ending) {
            if (auto found = transactions_.find(*transaction); found != transactions_.end() && found->second.closed) {
                actor_zeta::promise<core::result_wrapper_t<slot_id_t>> promise(resource_);
                auto future = promise.get_future();
                promise.set_value(make_error(core::error_code_t::connection_closed, "the connection is closed"));
                return future;
            }
        }
        const auto timeout = std::chrono::milliseconds{checkout_timeout_ms_.load(std::memory_order_relaxed)};
        lease_request_t request{this, transaction, session, ending, timeout, alias_.name, statement};
        return backend_pool_.acquire(request);
    }

    backend_actor_t::unique_future<core::error_t> backend_actor_t::run_steps(std::uint64_t transaction,
                                                                             session_id_t session,
                                                                             std::vector<step_t> steps,
                                                                             std::optional<statement_key_t> statement) {
        for (auto& step : steps) {
            if (step.step) {
                const bool ends = *step.step == transaction_step_t::commit ||
                                  *step.step == transaction_step_t::rollback ||
                                  *step.step == transaction_step_t::unpin;
                if (ends && !backend_pool_.pinned(this, transaction)) {
                    continue;
                }
                auto slot = co_await acquire_slot(transaction, session, ends);
                if (slot.has_error()) {
                    co_return slot.error();
                }
                auto refused = co_await backend_pool_.step_on_slot(slot.value(), this, *step.step, std::move(step.savepoint));
                if (refused.contains_error()) {
                    refused = backend_pool_.alias_error(alias_.name, std::move(refused));
                    report_failure(statement, refused);
                }
                backend_pool_.release(slot.value(), ends);
                if (refused.contains_error()) {
                    co_return refused;
                }
                continue;
            }
            auto written = co_await write(step.pinned ? std::optional<std::uint64_t>{transaction} : std::nullopt,
                                          session,
                                          std::move(step.sql),
                                          write_kind_t::insert);
            if (written.has_error()) {
                co_return written.error();
            }
        }
        co_return core::error_t::no_error();
    }

    backend_actor_t::unique_future<rows_answer_t> backend_actor_t::read(std::optional<std::uint64_t> transaction,
                                                                        session_id_t session,
                                                                        std::optional<statement_key_t> statement,
                                                                        std::string sql,
                                                                        std::vector<std::optional<std::string>> declared,
                                                                        std::vector<components::types::complex_logical_type> types,
                                                                        core::date::time_zone_t timezone,
                                                                        bool as_answered) {
        auto slot = co_await acquire_slot(transaction, session, false, statement);
        if (slot.has_error()) {
            co_return slot.error();
        }
        if (auto failed = failure_of(statement); failed.contains_error()) {
            backend_pool_.release(slot.value(), false);
            co_return failed;
        }
        actor_zeta::promise<rows_answer_t> promise(resource_);
        auto answer = promise.get_future();
        auto sent = backend_pool_.read_on_slot(slot.value(),
                                                 this,
                                             std::move(sql),
                                             std::move(declared),
                                             std::move(types),
                                             timezone,
                                             as_answered,
                                             backend_pool_.metadata());
        reads_.push_back(running_read_t{slot.value(), statement, std::move(sent), std::move(promise)});
        auto rows = co_await std::move(answer);
        if (rows.has_error()) {
            co_return rows.error();
        }
        co_return std::move(rows.value());
    }

    backend_actor_t::unique_future<core::result_wrapper_t<write_answer_t>> backend_actor_t::write(std::optional<std::uint64_t> transaction,
                                                                                                  session_id_t session,
                                                                                                  std::string sql,
                                                                                                  write_kind_t kind,
                                                                                                  bool strict_store,
                                                                                                  qualified_name_t tbl) {
        auto slot = co_await acquire_slot(transaction, session, false, std::nullopt);
        if (slot.has_error()) {
            co_return slot.error();
        }
        auto future = backend_pool_.write_on_slot(slot.value(), this, std::move(sql), kind, strict_store, std::move(tbl));
        auto result = co_await std::move(future);
        backend_pool_.release(slot.value(), false);
        if (result.has_error()) {
            co_return backend_pool_.alias_error(alias_.name, result.error());
        }
        co_return std::move(result);
    }

    core::result_wrapper_t<services::disk::fetch_batch_t>
    backend_actor_t::open_cursor(std::vector<components::vector::data_chunk_t> pages,
                std::vector<components::types::complex_logical_type> types) {
        const auto id = next_cursor_id_++;
        cursors_.emplace(id, cursor_t{std::move(pages), 0, std::move(types)});
        auto batch = next_page(id);
        if (batch.has_error()) {
            return batch.error();
        }
        return std::move(batch.value());
    }

    core::result_wrapper_t<services::disk::fetch_batch_t> backend_actor_t::next_page(std::uint64_t cursor_id) {
        auto found = cursors_.find(cursor_id);
        if (found == cursors_.end()) {
            return make_error(core::error_code_t::invalid_parameter,
                              "the backend of OtterStax has no cursor " + std::to_string(cursor_id));
        }
        auto& cursor = found->second;
        while (cursor.index < cursor.pages.size() && cursor.pages[cursor.index].size() == 0) {
            ++cursor.index;
        }
        if (cursor.index == cursor.pages.size()) {
            std::pmr::vector<components::types::complex_logical_type> types{cursor.types.begin(),
                                                                            cursor.types.end(),
                                                                            resource_};
            auto empty = std::make_unique<components::vector::data_chunk_t>(resource_, types, 1);
            empty->set_cardinality(0);
            cursors_.erase(found);
            return services::disk::fetch_batch_t{std::move(empty), cursor_id};
        }
        // Zero-copy handoff: pages are already <= DEFAULT_VECTOR_CAPACITY in target types.
        auto page = std::make_unique<components::vector::data_chunk_t>(std::move(cursor.pages[cursor.index++]));
        return services::disk::fetch_batch_t{std::move(page), cursor_id};
    }

    std::pmr::vector<components::vector::data_chunk_t>
    backend_actor_t::returned_rows(std::vector<components::vector::data_chunk_t> pages) {
        std::pmr::vector<components::vector::data_chunk_t> out{resource_};
        out.reserve(pages.size());
        for (auto& page : pages) {
            if (page.size() > 0) {
                out.push_back(std::move(page));
            }
        }
        return out;
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
    backend_actor_t::open_scan(session_id_t session,
              oid_t table_oid,
              std::int64_t limit,
              std::vector<std::size_t> projected_cols,
              components::table::transaction_data txn) {
        std::optional<std::uint64_t> transaction;
        std::vector<step_t> steps;
        std::string sql;
        std::vector<std::optional<std::string>> declared;
        std::vector<components::types::complex_logical_type> types;
        {
            OTX_ZONE_N("backend_actor::open_scan");
            auto tbl = table(table_oid);
            if (!tbl) {
                co_return make_error(core::error_code_t::undefined_object,
                                     "the backend of OtterStax has no table of oid " +
                                         std::to_string(static_cast<std::uint32_t>(table_oid)));
            }
            tbl->columns = visible_columns(*tbl, txn.transaction_id);
            std::vector<std::size_t> positions{projected_cols.begin(), projected_cols.end()};
            if (positions.empty()) {
                positions.reserve(tbl->columns.size());
                for (std::size_t i = 0; i < tbl->columns.size(); ++i) {
                    positions.push_back(i);
                }
            }
            types.reserve(positions.size());
            declared.reserve(positions.size());
            for (auto position : positions) {
                if (position >= tbl->columns.size()) {
                    co_return make_error(core::error_code_t::protocol_violation,
                                         "a scan of \"" + tbl->name.to_string() + "\" asked for column " +
                                             std::to_string(position) + " of " +
                                             std::to_string(tbl->columns.size()));
                }
                types.push_back(named_column_type(tbl->columns[position]));
                declared.push_back(declared_column_type(tbl->columns[position]));
            }
            auto generated = generate_scan_sql(resource_, alias_.kind, *tbl, positions, limit);
            if (generated.has_error()) {
                co_return generated.error();
            }
            sql = std::move(generated.value());
            transaction = pin_of(txn, session);
            if (transaction) {
                steps = before_statement(txn, session);
            }
        }
        if (!steps.empty()) {
            auto refused = co_await run_steps(txn.transaction_id, session, std::move(steps), statement_of(txn));
            if (refused.contains_error()) {
                co_return refused;
            }
        }
        if (backend_pool_.fetch_mode() == fetch_mode_t::stream) {
            co_return co_await open_stream_cursor(transaction,
                                                   session,
                                                   statement_of(txn),
                                                   std::move(sql),
                                                   std::move(declared),
                                                   std::move(types),
                                                   {});
        }
        auto rows = co_await read(transaction,
                                  session,
                                  statement_of(txn),
                                  std::move(sql),
                                  std::move(declared),
                                  types,
                                  {});
        if (rows.has_error()) {
            co_return rows.error();
        }
        co_return open_cursor(std::move(rows.value()), std::move(types));
    }

    backend_actor_t::unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
    backend_actor_t::open_block(execution_context_t ctx,
               std::pmr::string request,
               components::vector::storage_parameters parameters) {
        std::optional<std::uint64_t> transaction;
        std::vector<step_t> steps;
        std::string sql;
        std::vector<std::optional<std::string>> declared;
        std::vector<components::types::complex_logical_type> types;
        {
            OTX_ZONE_N("backend_actor::open_block");
            auto found = takes_.find(std::string{request});
            if (found == takes_.end()) {
                co_return make_error(core::error_code_t::internal_error,
                                     "the backend of OtterStax has no take \"" + std::string{request} + "\"");
            }
            const auto& take = found->second;
            auto generated = take_sql(resource_,
                                      alias_.kind,
                                      take,
                                      blocks_,
                                      [this](oid_t oid) { return table(oid); },
                                      &parameters,
                                      false,
                                      false,
                                      clock_of(ctx));
            if (generated.has_error()) {
                co_return generated.error();
            }
            sql = std::move(generated.value());
            types = take.types;
            if (!take.table_read) {
                const auto& block = *blocks_.at(take.block);
                declared.reserve(take.types.size());
                for (const auto& type : take.types) {
                    std::optional<std::string> matched;
                    const auto name = type.has_alias() ? type.alias() : std::string{};
                    for (const auto& detached : block.tables) {
                        auto tbl = table(detached.oid);
                        if (!tbl || matched) {
                            continue;
                        }
                        for (const auto& column : visible_columns(*tbl, ctx.txn.transaction_id)) {
                            if (column.name == name && !column.remote_type.empty() && column.type == type) {
                                matched = column.remote_type;
                                break;
                            }
                        }
                    }
                    declared.push_back(std::move(matched));
                }
            } else if (auto tbl = table(take.table)) {
                if (take.columns.empty()) {
                    declared.reserve(tbl->columns.size());
                    for (const auto& column : tbl->columns) {
                        declared.push_back(declared_column_type(column));
                    }
                } else {
                    const auto seen = visible_columns(*tbl, ctx.txn.transaction_id);
                    declared.reserve(take.columns.size());
                    for (auto position : take.columns) {
                        if (position < seen.size()) {
                            declared.push_back(declared_column_type(seen[position]));
                        }
                    }
                }
            }
            transaction = pin_of(ctx.txn, ctx.session);
            if (transaction) {
                steps = before_statement(ctx.txn, ctx.session);
            }
        }
        if (!steps.empty()) {
            auto refused = co_await run_steps(ctx.txn.transaction_id,
                                              ctx.session,
                                              std::move(steps),
                                              statement_of(ctx.txn));
            if (refused.contains_error()) {
                co_return refused;
            }
        }
        if (backend_pool_.fetch_mode() == fetch_mode_t::stream) {
            co_return co_await open_stream_cursor(transaction,
                                                   ctx.session,
                                                   statement_of(ctx.txn),
                                                   std::move(sql),
                                                   std::move(declared),
                                                   std::move(types),
                                                   backend_session_zone);
        }
        auto rows = co_await read(transaction,
                                  ctx.session,
                                  statement_of(ctx.txn),
                                  std::move(sql),
                                  std::move(declared),
                                  types,
                                  backend_session_zone);
        if (rows.has_error()) {
            co_return rows.error();
        }
        co_return open_cursor(std::move(rows.value()), std::move(types));
    }

    backend_actor_t::unique_future<core::result_wrapper_t<std::vector<std::string>>>
    backend_actor_t::explain_statement(execution_context_t ctx, std::string sql, std::string expected, bool is_write) {
        std::vector<std::string> lines;
        std::optional<std::uint64_t> transaction;
        std::vector<step_t> steps;
        {
            OTX_ZONE_N("backend_actor::explain_statement");
            lines.push_back("Remote SQL: " + sql);
            lines.push_back("Expected: " + expected);
            if (!capabilities_.explain_mutations) {
                if (is_write) {
                    lines.push_back("Remote plan: not available, " + std::string{dialect_kind_name(alias_.kind)} +
                                    " does not explain a mutation");
                    co_return lines;
                }
            }
            transaction = pin_of(ctx.txn, ctx.session);
            if (transaction) {
                steps = before_statement(ctx.txn, ctx.session);
            }
        }
        if (!steps.empty()) {
            auto refused = co_await run_steps(ctx.txn.transaction_id,
                                              ctx.session,
                                              std::move(steps),
                                              statement_of(ctx.txn));
            if (refused.contains_error()) {
                co_return refused;
            }
        }
        const auto request = "EXPLAIN " + sql;
        auto rows = co_await read(transaction, ctx.session, statement_of(ctx.txn), request, {}, {}, {}, true);
        if (rows.has_error()) {
            co_return rows.error();
        }
        OTX_ZONE_N("backend_actor::explain_statement::answer");
        auto plan_lines = format_explain_plan(resource_, backend_pool_.casts(), request, rows.value());
        if (plan_lines.has_error()) {
            co_return plan_lines.error();
        }
        lines.insert(lines.end(),
                     std::make_move_iterator(plan_lines.value().begin()),
                     std::make_move_iterator(plan_lines.value().end()));
        co_return lines;
    }

    void backend_actor_t::forget_block(std::uint64_t block) {
        std::erase_if(takes_, [block](const auto& entry) { return entry.second.block == block; });
        blocks_.erase(block);
    }

    core::error_t backend_actor_t::refused_write(const execution_context_t& ctx, bool returning) const {
        if (!capabilities_.transactions) {
            if (in_block(ctx.txn)) {
                return make_error(core::error_code_t::unimplemented_yet,
                                  "connection \"" + alias_.name + "\" (" +
                                      std::string{dialect_kind_name(alias_.kind)} +
                                      ") has no transactions: a write inside a transaction block is not supported");
            }
        }
        if (!capabilities_.returning) {
            if (returning) {
                return make_error(core::error_code_t::unimplemented_yet,
                                  "RETURNING of a write to connection \"" + alias_.name + "\" (" +
                                      std::string{dialect_kind_name(alias_.kind)} + ") is not supported");
            }
        }
        return core::error_t::no_error();
    }
} // namespace otterstax::backends
