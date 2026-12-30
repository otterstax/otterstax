// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_session.hpp"
#include "backends/common/remote_names.hpp"
#include "backends/common/scan_sql.hpp"
#include "types/explain_text.hpp"

#include <actor-zeta/actor/actor_mixin.hpp>
#include <actor-zeta/actor/dispatch.hpp>
#include <actor-zeta/actor/dispatch_traits.hpp>
#include <actor-zeta/actor/implements.hpp>
#include <actor-zeta/detail/behavior_t.hpp>
#include <actor-zeta/detail/future.hpp>
#include <actor-zeta/detail/queue/enqueue_result.hpp>
#include <actor-zeta/mailbox/make_message.hpp>
#include <actor-zeta/mailbox/message.hpp>
#include <components/logical_plan/detached_block.hpp>
#include <components/planner/host_hooks.hpp>
#include <components/session/session.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/date/time_zone.hpp>
#include <services/disk/storage_contract.hpp>
#include <services/loop_thread.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <list>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace otterstax::backends {
    class backend_pool_t;
    enum class slot_id_t : std::size_t;

    // Concrete backend actor implementing the 18 storage_contract and 6 host messages over backend_pool_t.
    class backend_actor_t final : public actor_zeta::actor::actor_mixin<backend_actor_t> {
    public:
        template<typename T>
        using unique_future = actor_zeta::unique_future<T>;
        using execution_context_t = services::disk::execution_context_t;
        using session_id_t = components::session::session_id_t;

        backend_actor_t(std::pmr::memory_resource* resource,
                        alias_t alias,
                        session_id_t registration_session,
                        backend_pool_t& backend_pool);
        backend_actor_t(std::pmr::memory_resource* resource,
                        alias_t alias,
                        session_id_t registration_session,
                        backend_pool_t& backend_pool,
                        dialect_capabilities_t capabilities);
        backend_actor_t(const backend_actor_t&) = delete;
        backend_actor_t& operator=(const backend_actor_t&) = delete;
        ~backend_actor_t();

        std::pmr::memory_resource* resource() const noexcept { return resource_; }
        auto make_type() const noexcept -> const char* { return "otterstax_backend"; }
        const core::error_t& construction_error() const noexcept { return construction_error_; }
        std::uint64_t loop_passes() const noexcept { return loop_passes_.load(std::memory_order_relaxed); }
        void wake() noexcept;

        const alias_t& alias() const noexcept { return alias_; }
        const dialect_capabilities_t& capabilities() const noexcept { return capabilities_; }
        components::planner::backend_address_t backend_address() noexcept;
        const session_id_t& registration_session() const noexcept { return registration_session_; }

        void set_names_table(oid_t oid);
        void load_tables(std::vector<registered_table_t> tables);
        void stage_table(registered_table_t table);
        void stage_column(oid_t table, std::string name, std::string remote, std::string remote_type = {});
        void unstage_table(const qualified_name_t& name);
        void unstage_column(oid_t table, const std::string& name);
        std::optional<registered_table_t> table(oid_t oid) const;

        void set_peers(std::vector<backend_actor_t*> peers);
        void set_checkout_timeout(std::chrono::milliseconds timeout) noexcept;
        void set_unreachable_interval(std::chrono::milliseconds interval) noexcept;
        std::size_t pinned() const noexcept;
        std::size_t waiting() const noexcept;

        unique_future<core::result_wrapper_t<federation::discovered_tables_t>> send_discover(qualified_name_t scope);
        unique_future<void> send_end_session(session_id_t session);
        unique_future<void>
        send_fail_statement(std::uint64_t transaction_id, std::uint64_t command_id, core::error_t why);
        unique_future<void> send_begin_explain(session_id_t session);
        unique_future<std::vector<otterstax::explain::scan_t>> send_end_explain(session_id_t session);
        unique_future<core::result_wrapper_t<otterstax::explain::scan_t>>
        send_explain_insert(std::string relation, otterstax::explain::insert_t insert);

        // ---- storage_contract (18 messages, positional order) ----
        unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
        storage_fetch_next_batch(execution_context_t ctx,
                                 oid_t table_oid,
                                 std::uint64_t cursor_id,
                                 std::int64_t limit,
                                 std::vector<std::size_t> projected_cols);
        unique_future<void> storage_close_cursor(execution_context_t, oid_t, std::uint64_t cursor_id);
        unique_future<core::result_wrapper_t<std::uint64_t>> storage_total_rows(execution_context_t, oid_t);
        unique_future<core::result_wrapper_t<services::disk::write_receipt_t>>
        storage_append(execution_context_t ctx,
                       oid_t table_oid,
                       std::pmr::vector<oid_t> attoids,
                       std::pmr::vector<components::vector::data_chunk_t> data,
                       services::disk::insert_defaults_t defaults,
                       bool returning);
        unique_future<core::result_wrapper_t<services::disk::update_receipt_t>>
        storage_update(execution_context_t,
                       oid_t table_oid,
                       std::pmr::vector<components::vector::vector_t>,
                       std::pmr::vector<components::vector::data_chunk_t>,
                       bool);
        unique_future<core::result_wrapper_t<services::disk::write_receipt_t>>
        storage_delete_rows(execution_context_t, oid_t table_oid, components::table::row_id_batch_t, bool);
        unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
        create_storage_disk(execution_context_t ctx,
                            oid_t table_oid,
                            oid_t,
                            qualified_name_t name,
                            std::vector<components::table::column_definition_t> columns,
                            bool);
        unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
        mark_storage_dropped_many(execution_context_t ctx,
                                  std::pmr::vector<oid_t> table_oids,
                                  std::pmr::vector<qualified_name_t>);
        unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
        add_storage_column(execution_context_t ctx, oid_t table_oid, components::table::column_definition_t column);
        unique_future<core::result_wrapper_t<services::disk::ddl_reply_t>>
        stamp_column_dropped(execution_context_t ctx, oid_t table_oid, oid_t attoid);
        unique_future<core::error_t> storage_prepare(execution_context_t ctx, std::pmr::set<oid_t>);
        unique_future<void> storage_release_prepared(execution_context_t ctx, std::pmr::set<oid_t>);
        unique_future<core::error_t> abort_transaction(execution_context_t ctx,
                                                       components::table::revert_from_t from,
                                                       std::pmr::set<oid_t>);
        unique_future<core::result_wrapper_t<std::pmr::vector<services::disk::block_take_t>>>
        storage_offer(execution_context_t ctx,
                      components::logical_plan::detached_block_t block,
                      components::vector::storage_parameters parameters);
        unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
        storage_run_block(execution_context_t ctx,
                          std::pmr::string request,
                          std::uint64_t cursor_id,
                          components::vector::storage_parameters parameters);
        unique_future<void> storage_close_block(execution_context_t, std::uint64_t cursor_id);
        unique_future<void> storage_release_block(execution_context_t, std::pmr::string request);
        unique_future<core::result_wrapper_t<services::disk::write_receipt_t>>
        storage_run_write(execution_context_t ctx,
                          std::pmr::string request,
                          components::vector::storage_parameters parameters,
                          bool returning);

        // ---- host messages (positional order after storage_contract) ----
        unique_future<core::result_wrapper_t<federation::discovered_tables_t>> discover(qualified_name_t scope);
        unique_future<void> end_session(session_id_t session);
        unique_future<void> fail_statement(std::uint64_t transaction_id, std::uint64_t command_id, core::error_t why);
        unique_future<void> begin_explain(session_id_t session);
        unique_future<std::vector<otterstax::explain::scan_t>> end_explain(session_id_t session);
        unique_future<core::result_wrapper_t<otterstax::explain::scan_t>>
        explain_insert(std::string relation, otterstax::explain::insert_t insert);

        using contract_check = actor_zeta::implements<services::disk::storage_contract,
                                                      &backend_actor_t::storage_fetch_next_batch,
                                                      &backend_actor_t::storage_close_cursor,
                                                      &backend_actor_t::storage_total_rows,
                                                      &backend_actor_t::storage_append,
                                                      &backend_actor_t::storage_update,
                                                      &backend_actor_t::storage_delete_rows,
                                                      &backend_actor_t::create_storage_disk,
                                                      &backend_actor_t::mark_storage_dropped_many,
                                                      &backend_actor_t::add_storage_column,
                                                      &backend_actor_t::stamp_column_dropped,
                                                      &backend_actor_t::storage_prepare,
                                                      &backend_actor_t::storage_release_prepared,
                                                      &backend_actor_t::abort_transaction,
                                                      &backend_actor_t::storage_offer,
                                                      &backend_actor_t::storage_run_block,
                                                      &backend_actor_t::storage_close_block,
                                                      &backend_actor_t::storage_release_block,
                                                      &backend_actor_t::storage_run_write>;

        using dispatch_traits = actor_zeta::dispatch_traits<&backend_actor_t::storage_fetch_next_batch,
                                                            &backend_actor_t::storage_close_cursor,
                                                            &backend_actor_t::storage_total_rows,
                                                            &backend_actor_t::storage_append,
                                                            &backend_actor_t::storage_update,
                                                            &backend_actor_t::storage_delete_rows,
                                                            &backend_actor_t::create_storage_disk,
                                                            &backend_actor_t::mark_storage_dropped_many,
                                                            &backend_actor_t::add_storage_column,
                                                            &backend_actor_t::stamp_column_dropped,
                                                            &backend_actor_t::storage_prepare,
                                                            &backend_actor_t::storage_release_prepared,
                                                            &backend_actor_t::abort_transaction,
                                                            &backend_actor_t::storage_offer,
                                                            &backend_actor_t::storage_run_block,
                                                            &backend_actor_t::storage_close_block,
                                                            &backend_actor_t::storage_release_block,
                                                            &backend_actor_t::storage_run_write,
                                                            &backend_actor_t::discover,
                                                            &backend_actor_t::end_session,
                                                            &backend_actor_t::fail_statement,
                                                            &backend_actor_t::begin_explain,
                                                            &backend_actor_t::end_explain,
                                                            &backend_actor_t::explain_insert>;

        actor_zeta::behavior_t behavior(actor_zeta::mailbox::message* msg);

        [[nodiscard]] std::pair<bool, actor_zeta::detail::enqueue_result>
        enqueue_impl(actor_zeta::mailbox::message_ptr msg);

        template<typename ReturnType, typename... Args>
            requires(actor_zeta::type_traits::is_unique_future_v<ReturnType>)
        [[nodiscard]] ReturnType
        enqueue_impl(actor_zeta::actor::address_t sender, actor_zeta::mailbox::message_id cmd, Args&&... args) {
            using R = typename actor_zeta::type_traits::is_unique_future<ReturnType>::value_type;
            auto [msg, future] =
                actor_zeta::detail::make_message<R>(resource_, std::move(sender), cmd, std::forward<Args>(args)...);
            std::ignore = enqueue_impl(std::move(msg));
            return std::move(future);
        }

    private:
        struct step_t {
            std::optional<transaction_step_t> step;
            std::string savepoint;
            std::string sql;
            bool pinned{true};
        };

        struct savepoint_t {
            std::uint64_t sub_id{0};
            std::uint64_t command_id{0};
        };

        struct participant_t {
            session_id_t session;
            bool closed{false};
            bool preparing{false};
            bool pinned{false};
            bool began{false};
            std::uint64_t first_command{0};
            std::vector<savepoint_t> savepoints;
            std::vector<std::string> at_prepare;
            std::vector<std::string> on_abort;
            std::vector<oid_t> forget;
            std::vector<oid_t> created;
            bool prepared{false};
            // storage_prepare ran a COMMIT, or a DROP of a dialect without transactions: an abort cannot undo it.
            bool committed{false};
        };

        using fetch_answer_t = core::result_wrapper_t<services::disk::fetch_batch_t>;

        struct stream_pop_t {
            std::optional<fetch_answer_t> batch;
            bool finished{false};
        };

        struct cursor_t {
            std::vector<components::vector::data_chunk_t> pages;
            std::size_t index{0};
            std::vector<components::types::complex_logical_type> types;
            std::unique_ptr<stream_window_t> window{};
            std::optional<statement_key_t> statement{};
            session_id_t session{};
            std::optional<actor_zeta::promise<fetch_answer_t>> pending{};
        };

        struct in_flight_t {
            actor_zeta::mailbox::message_ptr msg;
            actor_zeta::behavior_t behavior;
        };

        struct running_read_t {
            slot_id_t slot{};
            std::optional<statement_key_t> statement;
            unique_future<rows_answer_t> rows;
            actor_zeta::promise<rows_answer_t> promise;
            bool answered{false};
        };

        struct running_stream_t {
            slot_id_t slot{};
            stream_window_t* window{nullptr}; // Owned by cursors_ or closing_cursors_ until done.
            unique_future<void> done;
        };

        struct failed_statement_t {
            core::error_t why;
            std::chrono::steady_clock::time_point at;
        };

        struct insert_progress_t {
            std::uint64_t transaction{0};
            std::uint64_t command{0};
            oid_t table{components::catalog::INVALID_OID};
            std::uint64_t next_row_offset{0};
        };

        [[nodiscard]] core::error_t make_error(core::error_code_t code, const std::string& what) const;
        [[nodiscard]] bool owns(const qualified_name_t& name) const;
        void loop_body();
        participant_t& participant(const components::table::transaction_data& txn, const session_id_t& session);
        std::optional<std::uint64_t> pin_of(const components::table::transaction_data& txn,
                                            const session_id_t& session);
        std::vector<step_t> before_statement(const components::table::transaction_data& txn,
                                             const session_id_t& session);
        static std::vector<step_t> rollback_steps(participant_t& state);
        void end_tables(std::uint64_t transaction, bool committed);
        static std::optional<statement_key_t>
        statement_of(const components::table::transaction_data& txn) noexcept;
        core::error_t failure_of(const std::optional<statement_key_t>& statement) const;
        bool stop_statement(const statement_key_t& statement, const core::error_t& why);
        void report_failure(const std::optional<statement_key_t>& statement, const core::error_t& why);
        bool settle_reads();
        bool settle_streams();
        bool pump_streams();
        void reap_closed_cursors();
        void cancel_session_cursors(const session_id_t& session);
        [[nodiscard]] bool is_stream_cursor(std::uint64_t cursor_id) const;
        [[nodiscard]] services::disk::fetch_batch_t
        empty_batch(std::uint64_t cursor_id, const std::vector<components::types::complex_logical_type>& types) const;
        stream_pop_t try_pop_stream_batch(std::uint64_t cursor_id, cursor_t& cursor);
        std::map<std::uint64_t, cursor_t>::iterator retire_cursor(std::map<std::uint64_t, cursor_t>::iterator it);
        void close_cursor(std::uint64_t cursor_id);
        unique_future<fetch_answer_t> next_page_async(std::uint64_t cursor_id);
        unique_future<fetch_answer_t> open_stream_cursor(std::optional<std::uint64_t> transaction,
                                                         session_id_t session,
                                                         std::optional<statement_key_t> statement,
                                                         std::string sql,
                                                         std::vector<std::optional<std::string>> declared,
                                                         std::vector<components::types::complex_logical_type> types,
                                                         core::date::time_zone_t timezone,
                                                         bool as_answered = false);
        unique_future<core::result_wrapper_t<slot_id_t>> acquire_slot(std::optional<std::uint64_t> transaction,
                                                                      const session_id_t& session,
                                                                      bool ending = false,
                                                                      std::optional<statement_key_t> statement = {});
        unique_future<core::error_t> run_steps(std::uint64_t transaction,
                                               session_id_t session,
                                               std::vector<step_t> steps,
                                               std::optional<statement_key_t> statement = {});
        unique_future<rows_answer_t> read(std::optional<std::uint64_t> transaction,
                                          session_id_t session,
                                          std::optional<statement_key_t> statement,
                                          std::string sql,
                                          std::vector<std::optional<std::string>> declared,
                                          std::vector<components::types::complex_logical_type> types,
                                          core::date::time_zone_t timezone,
                                          bool as_answered = false);
        unique_future<core::result_wrapper_t<write_answer_t>> write(std::optional<std::uint64_t> transaction,
                                                                    session_id_t session,
                                                                    std::string sql,
                                                                    write_kind_t kind,
                                                                    bool strict_store = false,
                                                                    qualified_name_t tbl = {});
        core::result_wrapper_t<services::disk::fetch_batch_t>
        open_cursor(std::vector<components::vector::data_chunk_t> pages,
                    std::vector<components::types::complex_logical_type> types);
        core::result_wrapper_t<services::disk::fetch_batch_t> next_page(std::uint64_t cursor_id);
        std::pmr::vector<components::vector::data_chunk_t>
        returned_rows(std::vector<components::vector::data_chunk_t> pages);
        unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
        open_scan(session_id_t session,
                  oid_t table_oid,
                  std::int64_t limit,
                  std::vector<std::size_t> projected_cols,
                  components::table::transaction_data txn);
        unique_future<core::result_wrapper_t<services::disk::fetch_batch_t>>
        open_block(execution_context_t ctx,
                   std::pmr::string request,
                   components::vector::storage_parameters parameters);
        unique_future<core::result_wrapper_t<std::vector<std::string>>>
        explain_statement(execution_context_t ctx, std::string sql, std::string expected, bool is_write);
        void forget_block(std::uint64_t block);
        core::error_t refused_write(const execution_context_t& ctx, bool returning) const;

        std::pmr::memory_resource* resource_;
        alias_t alias_;
        std::string folded_name_;
        dialect_capabilities_t capabilities_;
        session_id_t registration_session_;
        backend_pool_t& backend_pool_;
        core::error_t construction_error_{core::error_t::no_error()};

        std::mutex mutex_;
        std::condition_variable cv_;
        std::deque<actor_zeta::mailbox::message*> inbox_;
        bool poked_{false};
        std::atomic<bool> running_{true};
        std::atomic<std::uint64_t> loop_passes_{0};
        std::atomic<std::chrono::milliseconds::rep> checkout_timeout_ms_{
            std::chrono::milliseconds{std::chrono::seconds{60}}.count()};

        mutable std::mutex tables_mutex_;
        std::map<oid_t, registered_table_t> tables_;
        std::map<std::string, registered_table_t> staged_tables_;
        std::map<std::pair<oid_t, std::string>, std::pair<std::string, std::string>> staged_columns_;
        oid_t names_table_{components::catalog::INVALID_OID};

        std::mutex peers_mutex_;
        std::vector<backend_actor_t*> peers_;

        std::list<in_flight_t> in_flight_;
        std::map<std::uint64_t, cursor_t> cursors_;
        std::vector<std::unique_ptr<stream_window_t>> closing_cursors_;
        take_map_t takes_;
        block_map_t blocks_;
        std::uint64_t next_block_id_{1};
        std::map<std::uint64_t, participant_t> transactions_;
        std::uint64_t next_cursor_id_{1};
        std::uint64_t next_take_id_{1};
        std::map<session_id_t, insert_progress_t> inserts_;
        std::list<running_read_t> reads_;
        std::list<running_stream_t> streams_;
        std::map<session_id_t, std::vector<otterstax::explain::scan_t>> explaining_;
        std::map<statement_key_t, failed_statement_t> failed_;

        services::loop_thread_t loop_thread_;
    };
} // namespace otterstax::backends