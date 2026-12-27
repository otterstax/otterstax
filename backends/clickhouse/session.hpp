// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/scheduled_session_base.hpp"
#include "connectors/clickhouse/connector.hpp"

#include <memory>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::backends::clickhouse {
    // Extracts mutation IDs named in ClickHouse's synchronous mutation failure message.
    [[nodiscard]] std::vector<std::string> failed_mutations(std::string_view message);

    // ClickHouse session actor running on backend_pool_t.
    class clickhouse_session_t final : public scheduled_actor_session_t<clickhouse_session_t> {
        friend class scheduled_actor_session_t<clickhouse_session_t>;

    public:
        clickhouse_session_t(std::pmr::memory_resource* resource,
                             std::string log_label,
                             std::unique_ptr<ch::IConnector> connector,
                             const components::casts::cast_registry_t* casts);
        clickhouse_session_t(const clickhouse_session_t&) = delete;
        clickhouse_session_t& operator=(const clickhouse_session_t&) = delete;
        ~clickhouse_session_t() override;

        auto make_type() const noexcept -> const char* { return "otterstax_ch_session"; }

        unique_future<rows_t> read(std::string sql,
                                   std::vector<std::optional<std::string>> declared,
                                   std::vector<components::types::complex_logical_type> target_types,
                                   core::date::time_zone_t timezone,
                                   bool as_answered,
                                   backend_actor_t* waker);
        unique_future<void> stream_read(std::string sql,
                                        std::vector<std::optional<std::string>> declared,
                                        std::vector<components::types::complex_logical_type> target_types,
                                        core::date::time_zone_t timezone,
                                        bool as_answered,
                                        stream_window_t* window,
                                        backend_actor_t* waker);
        unique_future<core::result_wrapper_t<write_answer_t>>
        write(std::string sql, write_kind_t kind, qualified_name_t table, backend_actor_t* waker);
        unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
        discover(qualified_name_t scope, backend_actor_t* waker);

        using dispatch_traits = actor_zeta::dispatch_traits<&clickhouse_session_t::actor_read,
                                                            &clickhouse_session_t::actor_stream_read,
                                                            &clickhouse_session_t::actor_write,
                                                            &clickhouse_session_t::actor_step,
                                                            &clickhouse_session_t::actor_discover,
                                                            &clickhouse_session_t::read,
                                                            &clickhouse_session_t::stream_read,
                                                            &clickhouse_session_t::write,
                                                            &clickhouse_session_t::discover>;

    private:
        unique_future<void> dispatch_extra(actor_zeta::mailbox::message* msg);

        bool do_has_connector() const noexcept override { return static_cast<bool>(connector_); }
        core::error_t do_connect() override { return connector_->connect(); }
        bool do_is_closed() const noexcept override { return connector_->isClosed(); }
        bool do_is_connected() const noexcept override { return connector_->isConnected(); }
        bool do_is_transport_connected() const noexcept override {
            return connector_ && connector_->status() == ch::Status::Connected;
        }
        core::error_t do_try_reconnect() override { return connector_->tryReconnect(); }
        void do_close() override { connector_->close(); }
        void do_cancel() noexcept override { connector_->cancel(); }
        bool do_last_error_timed_out() const noexcept override { return connector_->last_error_timed_out(); }
        std::chrono::milliseconds do_statement_timeout() const noexcept override {
            return connector_->statement_timeout();
        }
        const char* do_dialect_name() const noexcept override { return "ClickHouse"; }

        template<typename R, typename Handler>
        auto run(std::string_view sql, Handler handler) {
            return run_connector_query<R, const ch::select_result_t&>(*connector_, sql, std::move(handler));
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
        [[nodiscard]] core::error_t kill_failed_mutation(const std::string& sql,
                                                         const qualified_name_t& table,
                                                         core::error_t failed);
        core::result_wrapper_t<federation::discovered_tables_t>
        do_discover(const qualified_name_t& scope) override;
        core::result_wrapper_t<federation::discovered_tables_t> discover_in(const qualified_name_t& scope);

        std::unique_ptr<ch::IConnector> connector_;
    };
} // namespace otterstax::backends::clickhouse
