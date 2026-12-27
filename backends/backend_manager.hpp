// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_actor.hpp"
#include "backends/common/backend_pool.hpp"
#include "catalog/registration.hpp"
#include "config/config.hpp"
#include "connectors/clickhouse/connector.hpp"
#include "connectors/mysql/connector.hpp"
#include "connectors/postgresql/connector.hpp"
#include "runtime/engine.hpp"

#include <actor-zeta.hpp>
#include <components/planner/host_hooks.hpp>
#include <components/session/session.hpp>
#include <core/result_wrapper.hpp>

#include <cstddef>
#include <memory>
#include <memory_resource>
#include <string_view>
#include <vector>

namespace otterstax::runtime {
    class runtime_t;
} // namespace otterstax::runtime

namespace otterstax::backends {
    struct connector_factories_t {
        ::mysql::connector_factory mysql = &::mysql::make_mysql_connector;
        ::pg::connector_factory postgres = &::pg::make_pg_connector;
        ::ch::connector_factory clickhouse = &::ch::make_ch_connector;
    };

    [[nodiscard]] std::size_t backends_threads(std::size_t configured, const config::ConnectionsConfig& connections);

    struct backend_manager_options_t {
        connector_factories_t connectors{};
        runtime::runtime_t* runtime = nullptr;
    };

    // Owns physical backend groups (pool + actors) and exposes engine primitives.
    class backend_manager_t final {
    public:
        backend_manager_t(std::pmr::memory_resource* resource, backend_manager_options_t options);
        backend_manager_t(const backend_manager_t&) = delete;
        backend_manager_t& operator=(const backend_manager_t&) = delete;
        ~backend_manager_t();

        [[nodiscard]] core::error_t open(const config::ConnectionsConfig& connections,
                                         const config::ConnectionRetryConfig& retry);

        [[nodiscard]] const std::vector<catalog::connection_discovery_t>& discovered() const noexcept {
            return discovered_;
        }
        [[nodiscard]] std::vector<catalog::configured_connection_t> connections() const;
        [[nodiscard]] backend_actor_t* actor(std::string_view alias) const noexcept;
        [[nodiscard]] const components::session::session_id_t& registration_session() const noexcept {
            return registration_session_;
        }
        [[nodiscard]] components::planner::primitives_t primitives() const noexcept;
        [[nodiscard]] std::size_t backend_pool_count() const noexcept { return groups_.size(); }

    private:
        std::pmr::memory_resource* resource_;
        backend_manager_options_t options_;
        components::session::session_id_t registration_session_;
        std::vector<catalog::connection_discovery_t> discovered_;
        std::vector<std::unique_ptr<backend_group_t>> groups_;
        std::vector<components::planner::backend_address_t> addresses_;
    };

    // Stores every s3 alias of `connections:` in the s3 connector actor; startup aborts on error.
    [[nodiscard]] core::error_t register_s3_aliases(std::pmr::memory_resource* resource,
                                                    actor_zeta::address_t s3_connector,
                                                    const config::ConnectionsConfig& connections);

    // Registers discovered tables in the engine's catalog on the registration session (no backend SQL).
    [[nodiscard]] core::error_t register_remote_tables(std::pmr::memory_resource* resource,
                                                       runtime::engine_t& engine,
                                                       backend_manager_t& remote,
                                                       std::string_view time_zone = "UTC");
} // namespace otterstax::backends
