// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/scheduled_session_base.hpp"
#include "backends/postgresql/chunk_converter.hpp"
#include "connectors/postgresql/connector.hpp"

#include <cstdint>
#include <memory>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::backends::postgresql {
    // True when PostgreSQL answers COMMIT with status tag ROLLBACK after an aborted transaction.
    [[nodiscard]] bool pg_commit_rolled_back(std::string_view command_status) noexcept;

    // PostgreSQL session actor running on backend_pool_t.
    class pg_session_t final : public scheduled_actor_session_t<pg_session_t> {
        friend class scheduled_actor_session_t<pg_session_t>;

    public:
        pg_session_t(std::pmr::memory_resource* resource,
                     std::string log_label,
                     std::unique_ptr<pg::IConnector> connector,
                     const components::casts::cast_registry_t* casts);
        pg_session_t(const pg_session_t&) = delete;
        pg_session_t& operator=(const pg_session_t&) = delete;
        ~pg_session_t() override;

        auto make_type() const noexcept -> const char* { return "otterstax_pg_session"; }

        unique_future<rows_t> read(std::string sql,
                                   std::vector<components::types::complex_logical_type> target_types,
                                   core::date::time_zone_t timezone,
                                   bool as_answered,
                                   std::uint64_t metadata,
                                   backend_actor_t* waker);
        unique_future<void> stream_read(std::string sql,
                                        std::vector<components::types::complex_logical_type> target_types,
                                        core::date::time_zone_t timezone,
                                        bool as_answered,
                                        std::uint64_t metadata,
                                        stream_window_t* window,
                                        backend_actor_t* waker);
        unique_future<core::result_wrapper_t<write_answer_t>> write(std::string sql, backend_actor_t* waker);
        unique_future<core::error_t>
        step(transaction_step_t step, std::string savepoint, backend_actor_t* waker);
        unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
        discover(qualified_name_t scope, backend_actor_t* waker);

        using dispatch_traits = actor_zeta::dispatch_traits<&pg_session_t::actor_read,
                                                            &pg_session_t::actor_stream_read,
                                                            &pg_session_t::actor_write,
                                                            &pg_session_t::actor_step,
                                                            &pg_session_t::actor_discover,
                                                            &pg_session_t::read,
                                                            &pg_session_t::stream_read,
                                                            &pg_session_t::write,
                                                            &pg_session_t::step,
                                                            &pg_session_t::discover>;

    private:
        unique_future<void> dispatch_extra(actor_zeta::mailbox::message* msg);

        bool do_has_connector() const noexcept override { return static_cast<bool>(connector_); }
        core::error_t do_connect() override { return connector_->connect(); }
        bool do_is_closed() const noexcept override { return connector_->isClosed(); }
        bool do_is_connected() const noexcept override { return connector_->isConnected(); }
        bool do_is_transport_connected() const noexcept override { return true; }
        core::error_t do_try_reconnect() override { return connector_->tryReconnect(); }
        void do_close() override { connector_->close(); }
        void do_cancel() noexcept override { connector_->cancel(); }
        bool do_last_error_timed_out() const noexcept override { return connector_->last_error_timed_out(); }
        std::chrono::milliseconds do_statement_timeout() const noexcept override {
            return connector_->statement_timeout();
        }
        const char* do_dialect_name() const noexcept override { return "PostgreSQL"; }
        bool do_supports_transactions() const noexcept override { return true; }
        bool do_update_last_used_on_stream_cancel() const noexcept override { return true; }
        bool do_in_transaction() const noexcept override { return txn_.in_transaction; }
        bool do_is_broken() const noexcept override { return txn_.is_broken(); }
        core::error_t do_broken_error(std::string_view what) const override;
        void do_note_failure(const core::error_t& failed) override;
        core::error_t do_check_session() override;
        core::error_t do_execute(std::string_view sql) override;
        core::error_t do_commit() override;
        core::error_t do_step(transaction_step_t step, std::string savepoint) override;

        template<typename R, typename Handler>
        auto run(std::string_view sql, Handler handler) {
            return run_connector_query<R, PGresult*>(*connector_, sql, std::move(handler));
        }

        [[nodiscard]] core::error_t fetch_enums();
        rows_answer_t do_read(const std::string& sql,
                              const std::vector<std::optional<std::string>>& declared,
                              const std::vector<components::types::complex_logical_type>& target_types,
                              core::date::time_zone_t timezone,
                              bool as_answered,
                              std::uint64_t metadata) override;
        stream_run_result_t
        do_stream_once(const std::string& sql,
                       const std::vector<std::optional<std::string>>& declared,
                       const std::vector<components::types::complex_logical_type>& target_types,
                       core::date::time_zone_t timezone,
                       bool as_answered,
                       std::uint64_t metadata,
                       stream_window_t* window,
                       std::chrono::steady_clock::time_point deadline) override;
        core::result_wrapper_t<write_answer_t>
        do_write(const std::string& sql, write_kind_t kind, const qualified_name_t& table) override;
        core::result_wrapper_t<federation::discovered_tables_t>
        do_discover(const qualified_name_t& scope) override;

        std::unique_ptr<pg::IConnector> connector_;
        sql_transaction_t txn_;
        pg_enum_oid_map enums_;
        std::uint64_t enums_metadata_{0};
    };
} // namespace otterstax::backends::postgresql
