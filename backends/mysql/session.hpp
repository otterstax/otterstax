// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/scheduled_session_base.hpp"
#include "connectors/mysql/connector.hpp"

#include <cstdint>
#include <memory>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::backends::mysql {
    // Extracts matched rows (the first of three numbers) from MySQL's ER_UPDATE_INFO message.
    [[nodiscard]] std::optional<std::uint64_t> mysql_update_rows_matched(std::string_view info);

    // MySQL session actor running on backend_pool_t.
    class mysql_session_t final : public scheduled_actor_session_t<mysql_session_t> {
        friend class scheduled_actor_session_t<mysql_session_t>;

    public:
        mysql_session_t(std::pmr::memory_resource* resource,
                        std::string log_label,
                        const components::casts::cast_registry_t* casts);
        mysql_session_t(const mysql_session_t&) = delete;
        mysql_session_t& operator=(const mysql_session_t&) = delete;
        ~mysql_session_t() override;

        auto make_type() const noexcept -> const char* { return "otterstax_mysql_session"; }

        // Exposed so ::mysql::connector_factory can bind the connector to this session's io_context.
        [[nodiscard]] boost::asio::io_context& io() noexcept { return io_; }
        void attach(std::unique_ptr<::mysql::IConnector> connector);

        unique_future<rows_t> read(std::string sql,
                                   std::vector<components::types::complex_logical_type> target_types,
                                   core::date::time_zone_t timezone,
                                   bool as_answered,
                                   backend_actor_t* waker);
        unique_future<void> stream_read(std::string sql,
                                        std::vector<components::types::complex_logical_type> target_types,
                                        core::date::time_zone_t timezone,
                                        bool as_answered,
                                        stream_window_t* window,
                                        backend_actor_t* waker);
        unique_future<core::result_wrapper_t<write_answer_t>>
        write(std::string sql, write_kind_t kind, bool strict_store, backend_actor_t* waker);
        unique_future<core::error_t> step(transaction_step_t step, std::string savepoint, backend_actor_t* waker);
        unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
        discover(qualified_name_t scope, backend_actor_t* waker);

        using dispatch_traits = actor_zeta::dispatch_traits<&mysql_session_t::actor_read,
                                                            &mysql_session_t::actor_stream_read,
                                                            &mysql_session_t::actor_write,
                                                            &mysql_session_t::actor_step,
                                                            &mysql_session_t::actor_discover,
                                                            &mysql_session_t::read,
                                                            &mysql_session_t::stream_read,
                                                            &mysql_session_t::write,
                                                            &mysql_session_t::step,
                                                            &mysql_session_t::discover>;

    private:
        unique_future<void> dispatch_extra(actor_zeta::mailbox::message* msg);

        bool do_has_connector() const noexcept override { return static_cast<bool>(connector_); }
        core::error_t do_connect() override { return connector_->connect(); }
        bool do_is_closed() const noexcept override { return connector_->isClosed(); }
        bool do_is_connected() const noexcept override { return connector_->isConnected(); }
        bool do_is_transport_connected() const noexcept override {
            return connector_ && connector_->status() == ::mysql::Status::Connected;
        }
        core::error_t do_try_reconnect() override { return connector_->tryReconnect(); }
        void do_close() override { connector_->close(); }
        void do_cancel() noexcept override { connector_->cancel(); }
        bool do_last_error_timed_out() const noexcept override { return connector_->last_error_timed_out(); }
        std::chrono::milliseconds do_statement_timeout() const noexcept override {
            return connector_->statement_timeout();
        }
        const char* do_dialect_name() const noexcept override { return "MySQL"; }
        bool do_supports_transactions() const noexcept override { return true; }
        bool do_update_last_used_on_stream_cancel() const noexcept override { return true; }
        bool do_in_transaction() const noexcept override { return txn_.in_transaction; }
        bool do_is_broken() const noexcept override { return txn_.is_broken(); }
        core::error_t do_broken_error(std::string_view what) const override;
        void do_note_failure(const core::error_t& failed) override;
        core::error_t do_check_write(bool strict_store) const override;
        core::error_t do_check_session() override;
        core::error_t do_execute(std::string_view sql) override;
        core::error_t do_step(transaction_step_t step, std::string savepoint) override;

        template<typename R, typename Handler>
        auto run(std::string_view sql, Handler handler) {
            return run_connector_query<R, const ::boost::mysql::results&>(*connector_, sql, std::move(handler));
        }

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
        core::result_wrapper_t<federation::discovered_tables_t> discover_in(const qualified_name_t& scope);

        std::unique_ptr<::mysql::IConnector> connector_;
        bool strict_session_{false};
        sql_transaction_t txn_;
    };
} // namespace otterstax::backends::mysql
