// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/backend_manager.hpp"

#include "backends/clickhouse/session.hpp"
#include "backends/connection_retry.hpp"
#include "backends/mysql/session.hpp"
#include "backends/postgresql/session.hpp"
#include "catalog/registration.hpp"
#include "config/connections/connection_config_reader.hpp"
#include "connectors/s3/manager.hpp"
#include "connectors/s3/s3_connect_params.hpp"
#include "otterbrix/operators/engine_requests.hpp"
#include "runtime/runtime.hpp"
#include "utility/logger.hpp"
#include "utility/parse_port.hpp"
#include "utility/session.hpp"
#include "utility/tracy_profiler.hpp"

#include <actor-zeta/spawn.hpp>
#include <components/session/session.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

namespace otterstax::backends {
    namespace {
        template<typename Descriptors>
        std::size_t opened_connections(const Descriptors& entries) noexcept {
            std::size_t total = 0;
            for (const auto& entry : entries) {
                total += static_cast<std::size_t>(std::max(1, entry.pool_size));
            }
            return total;
        }

        core::error_t invalid(std::pmr::memory_resource* resource,
                              backend_type_t kind,
                              const std::string& backend_name,
                              const std::string& what) {
            return core::error_t(core::error_code_t::invalid_parameter,
                                 std::pmr::string{("Invalid " + std::string{backend_type_name(kind)} + " backend '" +
                                                   backend_name + "': " + what)
                                                      .c_str(),
                                                  resource});
        }

        core::result_wrapper_t<std::uint16_t> port_of(std::pmr::memory_resource* resource,
                                                      backend_type_t kind,
                                                      const std::string& backend_name,
                                                      const std::string& port) {
            if (port.empty()) {
                return default_port(kind);
            }
            auto parsed = otterstax::parse_port(port, resource);
            if (parsed.has_error()) {
                return invalid(resource, kind, backend_name, std::string{parsed.error().what.c_str()});
            }
            return parsed.value();
        }

        struct open_group_result_t {
            backend_group_t* group{nullptr};
            backend_session_t* first_session{nullptr};
            bool reached{false};
            bool unusable{false};
        };

        std::vector<session_ptr> make_dialect_sessions(std::pmr::memory_resource* resource,
                                                       const connector_factories_t& connectors,
                                                       const config::BackendDesc& b,
                                                       std::uint16_t port,
                                                       const std::string& backend_label,
                                                       const components::casts::cast_registry_t* casts) {
            std::vector<session_ptr> sessions;
            sessions.reserve(static_cast<std::size_t>(b.pool.max_size));
            if (b.kind == backend_type_t::ClickHouse) {
                for (int i = 0; i < b.pool.max_size; ++i) {
                    ::ch::connect_params params;
                    params.host = b.host;
                    params.port = port;
                    params.username = b.username;
                    params.password = b.password;
                    params.database = b.database;
                    auto connector = connectors.clickhouse(resource, std::move(params), b.name);
                    connector->set_connect_timeout(std::chrono::milliseconds{b.pool.connect_timeout_ms});
                    connector->set_statement_timeout(std::chrono::milliseconds{b.pool.statement_timeout_ms});
                    auto session = make_session<clickhouse::clickhouse_session_t>(resource,
                                                                                  backend_label,
                                                                                  std::move(connector),
                                                                                  casts);
                    session->set_check_after_idle(std::chrono::milliseconds{b.pool.check_after_idle_ms});
                    sessions.push_back(std::move(session));
                }
            } else if (b.kind == backend_type_t::PostgreSQL) {
                const auto connect_secs =
                    std::chrono::ceil<std::chrono::seconds>(std::chrono::milliseconds{b.pool.connect_timeout_ms})
                        .count();
                for (int i = 0; i < b.pool.max_size; ++i) {
                    ::pg::connect_params params;
                    params.host = b.host;
                    params.port = port;
                    params.username = b.username;
                    params.password = b.password;
                    params.database = b.database;
                    params.connect_timeout_s = static_cast<std::uint32_t>(std::max<std::int64_t>(1, connect_secs));
                    auto connector = connectors.postgres(resource, std::move(params), b.name);
                    connector->set_connect_timeout(std::chrono::milliseconds{b.pool.connect_timeout_ms});
                    connector->set_statement_timeout(std::chrono::milliseconds{b.pool.statement_timeout_ms});
                    auto session =
                        make_session<postgresql::pg_session_t>(resource, backend_label, std::move(connector), casts);
                    session->set_check_after_idle(std::chrono::milliseconds{b.pool.check_after_idle_ms});
                    sessions.push_back(std::move(session));
                }
            } else {
                for (int i = 0; i < b.pool.max_size; ++i) {
                    auto session = make_session<mysql::mysql_session_t>(resource, backend_label, casts);
                    auto* raw = static_cast<mysql::mysql_session_t*>(session.get());
                    ::boost::mysql::connect_params params;
                    params.server_address.emplace_host_and_port(b.host, port);
                    params.username = b.username;
                    params.password = b.password;
                    params.database = b.database;
                    auto connector = connectors.mysql(resource, raw->io(), std::move(params), b.name);
                    connector->set_connect_timeout(std::chrono::milliseconds{b.pool.connect_timeout_ms});
                    connector->set_statement_timeout(std::chrono::milliseconds{b.pool.statement_timeout_ms});
                    raw->attach(std::move(connector));
                    session->set_check_after_idle(std::chrono::milliseconds{b.pool.check_after_idle_ms});
                    sessions.push_back(std::move(session));
                }
            }
            return sessions;
        }

        template<typename SleepFn>
        open_group_result_t open_backend_group(std::pmr::memory_resource* resource,
                                               log_t& log,
                                               const connector_factories_t& connectors,
                                               const config::BackendDesc& desc,
                                               const backend_key_t& key,
                                               std::uint16_t port,
                                               backend_pool_t::scheduler_t* scheduler,
                                               const config::ConnectionRetryConfig& retry,
                                               std::chrono::milliseconds retry_delay,
                                               std::vector<std::unique_ptr<backend_group_t>>& groups,
                                               SleepFn&& sleep_for) {
            const auto min_pool_size = static_cast<std::size_t>(desc.pool.effective_min_size());
            auto owned = std::make_unique<backend_group_t>(resource, key, scheduler);
            owned->pool_.set_unreachable_interval(std::chrono::milliseconds{desc.pool.connect_backoff_ms});
            owned->pool_.set_idle_timeout(std::chrono::milliseconds{desc.pool.idle_timeout_ms});
            owned->pool_.set_fetch_policy(
                desc.pool.fetch_mode == config::FetchMode::Stream ? fetch_mode_t::stream : fetch_mode_t::buffer,
                static_cast<std::size_t>(std::max<std::int32_t>(1, desc.pool.window_size)));
            const std::string backend_label = key.label();

            std::vector<session_ptr> sessions;
            bool unusable = false;
            const bool reached = open_with_retry(
                log,
                backend_type_name(desc.kind),
                desc.name,
                retry.max_attempts,
                retry_delay,
                [&]() -> std::optional<open_failure_t> {
                    sessions = make_dialect_sessions(resource,
                                                     connectors,
                                                     desc,
                                                     port,
                                                     backend_label,
                                                     &owned->pool_.casts());
                    const std::size_t eager =
                        std::min<std::size_t>(sessions.size(), std::max<std::size_t>(1, min_pool_size));
                    for (std::size_t i = 0; i < eager; ++i) {
                        if (auto failed = sessions[i]->connect(); failed.contains_error()) {
                            unusable = sessions[i]->session_refused();
                            return open_failure_t{
                                unusable ? open_failure_kind_t::unusable : open_failure_kind_t::unreachable,
                                core::error_t(failed.type, std::pmr::string{failed.what.c_str(), resource})};
                        }
                    }
                    for (std::size_t i = eager; i < sessions.size(); ++i) {
                        sessions[i]->mark_lazy();
                    }
                    return std::nullopt;
                },
                sleep_for);

            if (unusable) {
                return {nullptr, nullptr, false, true};
            }
            if (!reached) {
                sessions =
                    make_dialect_sessions(resource, connectors, desc, port, backend_label, &owned->pool_.casts());
                for (auto& session : sessions) {
                    session->mark_lazy();
                }
            }
            auto* first_session = sessions.empty() ? nullptr : sessions.front().get();
            owned->pool_.add_sessions(std::move(sessions), min_pool_size);
            auto* group = owned.get();
            groups.push_back(std::move(owned));
            return {group, first_session, reached, false};
        }

        core::result_wrapper_t<backend_actor_t*>
        spawn_group_actor(std::pmr::memory_resource* resource,
                          backend_group_t& group,
                          const config::BackendDesc& desc,
                          const std::string& alias_name,
                          const components::session::session_id_t& registration_session) {
            auto actor = actor_zeta::spawn<backend_actor_t>(resource,
                                                            alias_t{alias_name, desc.kind},
                                                            registration_session,
                                                            group.pool_);
            actor->set_checkout_timeout(std::chrono::milliseconds{desc.pool.checkout_timeout_ms});
            if (actor->construction_error().contains_error()) {
                return core::error_t(actor->construction_error().type,
                                     std::pmr::string{actor->construction_error().what, resource});
            }
            backend_actor_t* raw = actor.get();
            group.actors_.push_back(std::move(actor));
            group.aliases_.push_back(alias_name);
            return raw;
        }

        void log_shared_groups(log_t& log, const std::vector<std::unique_ptr<backend_group_t>>& groups) {
            for (const auto& group : groups) {
                if (group->aliases_.size() < 2) {
                    continue;
                }
                std::string names;
                for (const auto& alias : group->aliases_) {
                    names += names.empty() ? "" : ", ";
                    names += "\"" + alias + "\"";
                }
                log->info("connections {} share {}; pool size {}", names, group->pool_.key().label(), group->pool_.size());
            }
        }
    } // namespace

    std::size_t backends_threads(std::size_t configured, const config::ConnectionsConfig& connections) {
        std::size_t total = 0;
        if (!connections.backends.empty()) {
            for (const auto& b : connections.backends) {
                total += static_cast<std::size_t>(std::max(1, b.pool.max_size));
            }
        } else {
            total = opened_connections(connections.mysql) + opened_connections(connections.postgresql) +
                    opened_connections(connections.clickhouse);
        }
        if (configured == 0) {
            return std::max(otterstax::runtime::resolve_threads(0), total);
        }
        if (configured < total) {
            get_logger(logger_tag::BACKENDS)
                ->warn("service.runtime.backends.threads is {} but config.yaml opens {} remote connection(s): a "
                       "statement holds a backends thread for its whole remote call, so the surplus connections stay "
                       "idle and one slow connection can take every thread",
                       configured,
                       total);
        }
        return configured;
    }

    backend_manager_t::backend_manager_t(std::pmr::memory_resource* resource, backend_manager_options_t options)
        : resource_(resource)
        , options_(options)
        , registration_session_(components::session::session_id_t::generate_uid()) {
        OTX_ZONE_N("backend_manager_t::backend_manager_t");
        assert(resource_ != nullptr && "memory resource must not be null");
        assert(options_.runtime != nullptr && "the sessions run on the runtime's backends pool");
    }

    backend_manager_t::~backend_manager_t() {
        OTX_ZONE_N("backend_manager_t::~backend_manager_t");
        for (auto& group : groups_) {
            for (auto& actor : group->actors_) {
                actor->set_peers({});
            }
        }
        for (auto& group : groups_) {
            group->pool_.cancel_all();
        }
        options_.runtime->stop_backends();
        groups_.clear();
    }

    core::error_t backend_manager_t::open(const config::ConnectionsConfig& connections,
                                          const config::ConnectionRetryConfig& retry) {
        OTX_ZONE_N("backend_manager_t::open");
        auto log = get_logger(logger_tag::BACKENDS);

        auto resolved_res = config::resolve_connections_config(connections, resource_);
        if (resolved_res.has_error()) {
            log->error("{}", resolved_res.error().what.c_str());
            return resolved_res.error();
        }
        const auto& resolved = resolved_res.value();

        const auto retry_delay = std::chrono::milliseconds(std::max(0, retry.delay_ms));
        auto sleep_for = [](std::chrono::milliseconds delay) { std::this_thread::sleep_for(delay); };
        auto* scheduler = options_.runtime->backends_scheduler();

        struct opened_backend_t {
            const config::BackendDesc* desc{nullptr};
            backend_key_t key;
            backend_group_t* group{nullptr};
            backend_session_t* first_session{nullptr};
            bool reached{false};
            bool unusable{false};
        };
        std::map<std::string, opened_backend_t> backends_by_name;

        for (const auto& b : resolved.backends) {
            const auto kind = b.kind;
            auto port_res = port_of(resource_, kind, b.name, b.port);
            if (port_res.has_error()) {
                log->error("{}", port_res.error().what.c_str());
                return port_res.error();
            }
            const auto port = port_res.value();
            const backend_key_t key{kind, b.host, std::to_string(port), b.username, b.database};
            auto opened = open_backend_group(resource_,
                                             log,
                                             options_.connectors,
                                             b,
                                             key,
                                             port,
                                             scheduler,
                                             retry,
                                             retry_delay,
                                             groups_,
                                             sleep_for);
            backends_by_name.emplace(
                b.name,
                opened_backend_t{&b, key, opened.group, opened.first_session, opened.reached, opened.unusable});
        }

        for (const auto& a : resolved.aliases) {
            auto it = backends_by_name.find(a.backend);
            assert(it != backends_by_name.end() && "resolve_connections_config verified backend reference");
            const auto& bk = it->second;
            const auto kind = bk.key.dialect;

            if (bk.unusable) {
                discovered_.push_back(catalog::connection_discovery_t{
                    catalog::configured_connection_t{a.alias, kind, bk.key.database, a.schema, a.table, nullptr},
                    false,
                    federation::discovered_tables_t{resource_}});
                continue;
            }

            federation::discovered_tables_t tables{resource_};
            bool alias_reached = bk.reached;
            if (bk.reached) {
                const bool whole_server = kind != backend_type_t::PostgreSQL && a.table.empty();
                const qualified_name_t scope{core::connection_name_t{a.alias},
                                             core::dbname_t{whole_server ? std::string{} : bk.key.database},
                                             core::schema_t{a.schema},
                                             core::relname_t{a.table}};
                bool disc_unusable = false;
                alias_reached = open_with_retry(
                    log,
                    backend_type_name(kind),
                    a.alias,
                    retry.max_attempts,
                    retry_delay,
                    [&]() -> std::optional<open_failure_t> {
                        auto reply = bk.first_session->discover_now(scope);
                        if (reply.has_error()) {
                            disc_unusable = bk.first_session->session_refused();
                            const std::string msg =
                                "schema discovery: " + std::string{reply.error().what.data(), reply.error().what.size()};
                            return open_failure_t{
                                disc_unusable ? open_failure_kind_t::unusable : open_failure_kind_t::unreachable,
                                core::error_t(reply.error().type, std::pmr::string{msg.c_str(), resource_})};
                        }
                        tables = std::move(reply.value());
                        return std::nullopt;
                    },
                    sleep_for);
                if (disc_unusable) {
                    discovered_.push_back(catalog::connection_discovery_t{
                        catalog::configured_connection_t{a.alias, kind, bk.key.database, a.schema, a.table, nullptr},
                        false,
                        federation::discovered_tables_t{resource_}});
                    continue;
                }
            }

            auto spawned = spawn_group_actor(resource_, *bk.group, *bk.desc, a.alias, registration_session_);
            if (spawned.has_error()) {
                return spawned.error();
            }
            discovered_.push_back(catalog::connection_discovery_t{
                catalog::configured_connection_t{a.alias, kind, bk.key.database, a.schema, a.table, spawned.value()},
                alias_reached,
                std::move(tables)});
        }

        log_shared_groups(log, groups_);

        addresses_.clear();
        std::vector<backend_actor_t*> peers;
        for (const auto& entry : discovered_) {
            if (entry.connection.actor != nullptr) {
                addresses_.push_back(entry.connection.actor->backend_address());
                peers.push_back(entry.connection.actor);
            }
        }
        for (auto* peer : peers) {
            peer->set_peers(peers);
        }
        return core::error_t::no_error();
    }

    std::vector<catalog::configured_connection_t> backend_manager_t::connections() const {
        std::vector<catalog::configured_connection_t> out;
        out.reserve(discovered_.size());
        for (const auto& entry : discovered_) {
            if (entry.connection.actor != nullptr) {
                out.push_back(entry.connection);
            }
        }
        return out;
    }

    backend_actor_t* backend_manager_t::actor(std::string_view alias) const noexcept {
        for (const auto& entry : discovered_) {
            if (entry.connection.actor != nullptr && entry.connection.name == alias) {
                return entry.connection.actor;
            }
        }
        return nullptr;
    }

    components::planner::primitives_t backend_manager_t::primitives() const noexcept {
        return components::planner::primitives_t{addresses_};
    }

    core::error_t register_s3_aliases(std::pmr::memory_resource* resource,
                                      actor_zeta::address_t s3_connector,
                                      const config::ConnectionsConfig& connections) {
        OTX_ZONE_N("backends::register_s3_aliases");
        auto log = get_logger(logger_tag::BACKENDS);
        for (const auto& c : connections.s3) {
            conn::s3::connect_params params{
                .region = std::pmr::string{std::string_view{c.region}, resource},
                .access_key = std::pmr::string{std::string_view{c.access_key}, resource},
                .secret_key = std::pmr::string{std::string_view{c.secret_key}, resource},
                .session_token = std::pmr::string{std::string_view{c.session_token}, resource},
                .endpoint = std::pmr::string{std::string_view{c.endpoint}, resource},
                .alias = std::pmr::string{std::string_view{c.alias}, resource},
            };
            auto [needs_sched, stored] = actor_zeta::send(s3_connector,
                                                          &conn::s3::ConnectorManager::add_credentials,
                                                          session_hash_t{0},
                                                          std::move(params));
            // The s3 handler runs synchronously on the sender thread, so the future must settle here.
            if (stored.failed() || !stored.is_ready()) {
                log->error("Failed to register s3 alias '{}': actor rejected the request", c.alias);
                return core::error_t(
                    core::error_code_t::io_error,
                    std::pmr::string{("s3 alias '" + c.alias + "': actor rejected the request").c_str(), resource});
            }
            auto result = std::move(stored).take_ready();
            if (result.has_error()) {
                log->error("Failed to register s3 alias '{}': {}", c.alias, result.error().what.c_str());
                return core::error_t(result.error().type, std::pmr::string{result.error().what.c_str(), resource});
            }
            log->info("Registered s3 alias '{}' (endpoint='{}')", c.alias, c.endpoint);
        }
        return core::error_t::no_error();
    }

    core::error_t register_remote_tables(std::pmr::memory_resource* resource,
                                         runtime::engine_t& engine,
                                         backend_manager_t& remote,
                                         std::string_view time_zone) {
        OTX_ZONE_N("backends::register_remote_tables");
        // Runs even with no connections so the local database and default session place exist.
        catalog::engine_calls_t calls{
            [&engine, resource](const components::session::session_id_t& session, const std::string& sql) {
                auto plan = otterstax::engine::sql_plan(resource, sql);
                if (plan.has_error()) {
                    return components::cursor::make_cursor(resource, plan.error());
                }
                return engine.execute_plan_blocking(session, std::move(plan.value()));
            },
            [&engine](const components::session::session_id_t& session,
                      components::logical_plan::execution_plan_t plan) {
                return engine.execute_plan_blocking(session, std::move(plan));
            }};
        return catalog::register_connections(resource,
                                             calls,
                                             remote.registration_session(),
                                             remote.discovered(),
                                             time_zone);
    }
} // namespace otterstax::backends
