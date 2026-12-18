// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/remote_backends.hpp"

#include "backends/connection_retry.hpp"
#include "config/connections/connection_config_reader.hpp"
#include "otterbrix/federation/backend_agent.hpp"
#include "runtime/runtime.hpp"
#include "utility/logger.hpp"
#include "utility/parse_port.hpp"
#include "utility/tracy_profiler.hpp"

#include <actor-zeta/spawn.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <utility>

namespace otterstax::backends {
    namespace {
        // The connections config.yaml opens to one backend kind (legacy path).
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

        // The normalized port of a descriptor: dialect default when omitted, else a decimal
        // integer in 1..65535 (checked again because a descriptor may come from code).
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

        void attach_backend(std::pmr::memory_resource* resource,
                            const connector_factories_t& factories,
                            federation::backend_agent_t& agent,
                            const config::BackendDesc& b,
                            std::uint16_t port) {
            switch (b.kind) {
                case backend_type_t::MySQL: {
                    boost::mysql::connect_params params;
                    params.server_address.emplace_host_and_port(b.host, port);
                    params.username = b.username;
                    params.password = b.password;
                    params.database = b.database;
                    auto connector = factories.mysql(resource, agent.io(), std::move(params), b.name);
                    connector->set_connect_timeout(std::chrono::milliseconds{b.pool.connect_timeout_ms});
                    connector->set_statement_timeout(std::chrono::milliseconds{b.pool.statement_timeout_ms});
                    agent.attach(std::move(connector));
                    break;
                }
                case backend_type_t::PostgreSQL: {
                    pg::connect_params params;
                    params.host = b.host;
                    params.port = port;
                    params.username = b.username;
                    params.password = b.password;
                    params.database = b.database;
                    const auto connect_secs =
                        std::chrono::ceil<std::chrono::seconds>(std::chrono::milliseconds{b.pool.connect_timeout_ms})
                            .count();
                    params.connect_timeout_s = static_cast<std::uint32_t>(std::max<std::int64_t>(1, connect_secs));
                    auto connector = factories.postgres(resource, std::move(params), b.name);
                    connector->set_connect_timeout(std::chrono::milliseconds{b.pool.connect_timeout_ms});
                    connector->set_statement_timeout(std::chrono::milliseconds{b.pool.statement_timeout_ms});
                    agent.attach(std::move(connector));
                    break;
                }
                case backend_type_t::ClickHouse: {
                    ch::connect_params params;
                    params.host = b.host;
                    params.port = port;
                    params.username = b.username;
                    params.password = b.password;
                    params.database = b.database;
                    auto connector = factories.clickhouse(resource, std::move(params), b.name);
                    connector->set_connect_timeout(std::chrono::milliseconds{b.pool.connect_timeout_ms});
                    connector->set_statement_timeout(std::chrono::milliseconds{b.pool.statement_timeout_ms});
                    agent.attach(std::move(connector));
                    break;
                }
            }
            agent.set_check_after_idle(std::chrono::milliseconds{b.pool.check_after_idle_ms});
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

    remote_backends_t::remote_backends_t(std::pmr::memory_resource* resource, remote_backends_options_t options)
        : resource_(resource)
        , options_(options)
        , registration_session_(components::session::session_id_t::generate_uid()) {
        OTX_ZONE_N("remote_backends_t::remote_backends_t");
        assert(resource_ != nullptr && "memory resource must not be null");
        assert(options_.runtime != nullptr && "the agents run on the runtime's backends pool");
    }

    remote_backends_t::~remote_backends_t() {
        OTX_ZONE_N("remote_backends_t::~remote_backends_t");
        // The engine is gone: no statement reaches an actor any more. The running statements are
        // aborted, the pool joins its threads (no agent job runs or waits after that: an actor-zeta
        // actor is destroyed only off a pool that runs it), then each group destroys its actors and,
        // last, its pool (backend_group_t's declaration order).
        // No actor sends to another from here on: a read the cancel fails would, while they go.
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

    core::error_t remote_backends_t::open(const config::ConnectionsConfig& connections,
                                          const config::ConnectionRetryConfig& retry) {
        OTX_ZONE_N("remote_backends_t::open");
        auto log = get_logger(logger_tag::BACKENDS);

        // Normalize into the unified `backends` + `aliases` model (validates descriptors,
        // pool ranges, alias references, and legacy same-backend password consistency).
        auto resolved_res = config::resolve_connections_config(connections, resource_);
        if (resolved_res.has_error()) {
            log->error("{}", resolved_res.error().what.c_str());
            return resolved_res.error();
        }
        const auto& resolved = resolved_res.value();

        // Backends may accept connections a moment after their container is reported healthy:
        // opening one retries per service.connection_retry.
        const auto retry_delay = std::chrono::milliseconds(std::max(0, retry.delay_ms));
        auto sleep_for = [](std::chrono::milliseconds delay) { std::this_thread::sleep_for(delay); };
        auto* scheduler = options_.runtime->backends_scheduler();

        // Phase 1: open one backend_pool_t per BackendDesc (keyed by backend name, so two
        // entries targeting the same physical server stay isolated if configured that way).
        struct opened_backend_t {
            const config::BackendDesc* desc{nullptr};
            federation::backend_key_t key;
            backend_group_t* group{nullptr};
            federation::backend_agent_t* first_agent{nullptr};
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
            const federation::backend_key_t key{kind, b.host, std::to_string(port), b.username, b.database};
            const std::string backend_label = key.label();
            const auto min_pool_size = static_cast<std::size_t>(b.pool.effective_min_size());

            auto make_agents = [&] {
                std::vector<federation::backend_agent_ptr> agents;
                agents.reserve(static_cast<std::size_t>(b.pool.max_size));
                for (int i = 0; i < b.pool.max_size; ++i) {
                    agents.push_back(actor_zeta::spawn<federation::backend_agent_t>(resource_, backend_label));
                    attach_backend(resource_, options_.connectors, *agents.back(), b, port);
                }
                return agents;
            };

            std::vector<federation::backend_agent_ptr> agents;
            bool unusable = false;
            const bool reached = open_with_retry(
                log,
                backend_type_name(kind),
                b.name,
                retry.max_attempts,
                retry_delay,
                [&]() -> std::optional<open_failure_t> {
                    agents = make_agents();
                    // Open at least 1 agent for startup discovery, plus up to effective_min_size().
                    // Remaining slots stay lazy until demand grows.
                    const std::size_t eager =
                        std::min<std::size_t>(agents.size(), std::max<std::size_t>(1, min_pool_size));
                    for (std::size_t i = 0; i < eager; ++i) {
                        if (auto failed = agents[i]->connect(); failed.contains_error()) {
                            unusable = agents[i]->session_refused();
                            return open_failure_t{
                                unusable ? open_failure_kind_t::unusable : open_failure_kind_t::unreachable,
                                core::error_t(failed.type, std::pmr::string{failed.what.c_str(), resource_})};
                        }
                    }
                    for (std::size_t i = eager; i < agents.size(); ++i) {
                        agents[i]->mark_lazy();
                    }
                    return std::nullopt;
                },
                sleep_for);

            backend_group_t* group = nullptr;
            federation::backend_agent_t* first_agent = nullptr;
            if (!unusable) {
                if (!reached) {
                    agents = make_agents();
                    for (auto& agent : agents) {
                        agent->mark_lazy();
                    }
                }
                first_agent = agents.empty() ? nullptr : agents.front().get();
                auto owned = std::make_unique<backend_group_t>(resource_, key, scheduler);
                owned->pool_.set_unreachable_interval(std::chrono::milliseconds{b.pool.connect_backoff_ms});
                owned->pool_.set_idle_timeout(std::chrono::milliseconds{b.pool.idle_timeout_ms});
                owned->pool_.add_agents(std::move(agents), min_pool_size);
                group = owned.get();
                groups_.push_back(std::move(owned));
            }

            backends_by_name.emplace(b.name, opened_backend_t{&b, key, group, first_agent, reached, unusable});
        }

        // Phase 2: discover each alias's scope and spawn its alias_actor_t over its backend pool.
        for (const auto& a : resolved.aliases) {
            auto it = backends_by_name.find(a.backend);
            assert(it != backends_by_name.end() && "resolve_connections_config verified backend reference");
            const auto& bk = it->second;
            const auto kind = bk.key.dialect;

            if (bk.unusable) {
                discovered_.push_back(
                    catalog::connection_discovery_t{catalog::configured_connection_t{a.alias,
                                                                                     kind,
                                                                                     bk.key.database,
                                                                                     a.schema,
                                                                                     a.table,
                                                                                     nullptr},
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
                        auto* first_agent = bk.first_agent;
                        auto reply = first_agent->discover_now(scope);
                        if (reply.has_error()) {
                            disc_unusable = first_agent->session_refused();
                            const std::string msg =
                                "schema discovery: " +
                                std::string{reply.error().what.data(), reply.error().what.size()};
                            return open_failure_t{
                                disc_unusable ? open_failure_kind_t::unusable : open_failure_kind_t::unreachable,
                                core::error_t(reply.error().type, std::pmr::string{msg.c_str(), resource_})};
                        }
                        tables = std::move(reply.value());
                        return std::nullopt;
                    },
                    sleep_for);
                if (disc_unusable) {
                    discovered_.push_back(
                        catalog::connection_discovery_t{catalog::configured_connection_t{a.alias,
                                                                                         kind,
                                                                                         bk.key.database,
                                                                                         a.schema,
                                                                                         a.table,
                                                                                         nullptr},
                                                        false,
                                                        federation::discovered_tables_t{resource_}});
                    continue;
                }
            }

            auto actor = actor_zeta::spawn<federation::alias_actor_t>(
                resource_,
                federation::alias_t{a.alias, kind},
                registration_session_,
                bk.group->pool_);
            actor->set_checkout_timeout(std::chrono::milliseconds{bk.desc->pool.checkout_timeout_ms});
            if (actor->construction_error().contains_error()) {
                return core::error_t(actor->construction_error().type,
                                     std::pmr::string{actor->construction_error().what, resource_});
            }
            auto* raw = actor.get();
            bk.group->actors_.push_back(std::move(actor));
            bk.group->aliases_.push_back(a.alias);
            discovered_.push_back(catalog::connection_discovery_t{catalog::configured_connection_t{a.alias,
                                                                                                   kind,
                                                                                                   bk.key.database,
                                                                                                   a.schema,
                                                                                                   a.table,
                                                                                                   raw},
                                                                  alias_reached,
                                                                  std::move(tables)});
        }

        for (const auto& group : groups_) {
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

        addresses_.clear();
        std::vector<federation::alias_actor_t*> peers;
        for (const auto& discovery : discovered_) {
            if (discovery.connection.actor != nullptr) {
                addresses_.push_back(discovery.connection.actor->backend_address());
                peers.push_back(discovery.connection.actor);
            }
        }
        for (auto* peer : peers) {
            peer->set_peers(peers);
        }
        return core::error_t::no_error();
    }

    std::vector<catalog::configured_connection_t> remote_backends_t::connections() const {
        std::vector<catalog::configured_connection_t> out;
        out.reserve(discovered_.size());
        for (const auto& discovery : discovered_) {
            if (discovery.connection.actor != nullptr) {
                out.push_back(discovery.connection);
            }
        }
        return out;
    }

    federation::alias_actor_t* remote_backends_t::actor(std::string_view alias) const noexcept {
        for (const auto& discovery : discovered_) {
            if (discovery.connection.name == alias) {
                return discovery.connection.actor;
            }
        }
        return nullptr;
    }

    components::planner::primitives_t remote_backends_t::primitives() const noexcept {
        return components::planner::primitives_t{addresses_};
    }
} // namespace otterstax::backends
