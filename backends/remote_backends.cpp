// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/remote_backends.hpp"

#include "backends/connection_retry.hpp"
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
        // The connections config.yaml opens to one backend kind.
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
                              const std::string& alias,
                              const std::string& what) {
            return core::error_t(core::error_code_t::invalid_parameter,
                                 std::pmr::string{("Invalid " + std::string{backend_type_name(kind)} + " connection '" +
                                                   alias + "': " + what)
                                                      .c_str(),
                                                  resource});
        }

        // The normalized port of a descriptor: dialect default when omitted, else a decimal
        // integer in 1..65535 (checked again because a descriptor may come from code).
        core::result_wrapper_t<std::uint16_t> port_of(std::pmr::memory_resource* resource,
                                                      backend_type_t kind,
                                                      const std::string& alias,
                                                      const std::string& port) {
            if (port.empty()) {
                return default_port(kind);
            }
            auto parsed = otterstax::parse_port(port, resource);
            if (parsed.has_error()) {
                return invalid(resource, kind, alias, std::string{parsed.error().what.c_str()});
            }
            return parsed.value();
        }

        // A descriptor the connector can never accept: a malformed port or an out-of-range knob.
        template<typename Descriptor>
        core::error_t descriptor_error(std::pmr::memory_resource* resource, backend_type_t kind, const Descriptor& c) {
            if (auto port = port_of(resource, kind, c.alias, c.port); port.has_error()) {
                return port.error();
            }
            if (c.pool_size < 1) {
                return invalid(resource,
                               kind,
                               c.alias,
                               "pool_size must be at least 1 (got " + std::to_string(c.pool_size) + ")");
            }
            if (c.min_pool_size != -1 && (c.min_pool_size < 0 || c.min_pool_size > c.pool_size)) {
                return invalid(resource,
                               kind,
                               c.alias,
                               "min_pool_size must be between 0 and pool_size (" + std::to_string(c.pool_size) +
                                   "), got " + std::to_string(c.min_pool_size));
            }
            if (c.idle_timeout_ms < 0) {
                return invalid(resource, kind, c.alias, "idle_timeout_ms must be >= 0");
            }
            if (c.check_after_idle_ms < 0) {
                return invalid(resource, kind, c.alias, "check_after_idle_ms must be >= 0");
            }
            if (c.checkout_timeout_ms < 1) {
                return invalid(resource, kind, c.alias, "checkout_timeout_ms must be >= 1");
            }
            if (c.connect_timeout_ms < 1) {
                return invalid(resource, kind, c.alias, "connect_timeout_ms must be >= 1");
            }
            if (c.statement_timeout_ms < 0) {
                return invalid(resource, kind, c.alias, "statement_timeout_ms must be >= 0");
            }
            if (c.connect_backoff_ms < 0) {
                return invalid(resource, kind, c.alias, "connect_backoff_ms must be >= 0");
            }
            return core::error_t::no_error();
        }

        // The connector of one agent of `c`, built over the agent's io_context (MySQL).
        void attach(std::pmr::memory_resource* resource,
                    const connector_factories_t& factories,
                    federation::backend_agent_t& agent,
                    const config::MysqlConnectionDesc& c) {
            boost::mysql::connect_params params;
            const auto port = port_of(resource, backend_type_t::MySQL, c.alias, c.port).value(); // checked before
            params.server_address.emplace_host_and_port(c.host, port);
            params.username = c.username;
            params.password = c.password;
            params.database = c.database;
            auto connector = factories.mysql(resource, agent.io(), std::move(params), c.alias);
            connector->set_connect_timeout(std::chrono::milliseconds{c.connect_timeout_ms});
            connector->set_statement_timeout(std::chrono::milliseconds{c.statement_timeout_ms});
            agent.attach(std::move(connector));
            agent.set_check_after_idle(std::chrono::milliseconds{c.check_after_idle_ms});
        }

        void attach(std::pmr::memory_resource* resource,
                    const connector_factories_t& factories,
                    federation::backend_agent_t& agent,
                    const config::PgConnectionDesc& c) {
            pg::connect_params params;
            params.host = c.host;
            params.port = port_of(resource, backend_type_t::PostgreSQL, c.alias, c.port).value();
            params.username = c.username;
            params.password = c.password;
            params.database = c.database;
            params.schema = c.schema.empty() ? "public" : c.schema;
            params.table = c.table;
            const auto connect_secs =
                std::chrono::ceil<std::chrono::seconds>(std::chrono::milliseconds{c.connect_timeout_ms}).count();
            params.connect_timeout_s = static_cast<std::uint32_t>(std::max<std::int64_t>(1, connect_secs));
            auto connector = factories.postgres(resource, std::move(params), c.alias);
            connector->set_connect_timeout(std::chrono::milliseconds{c.connect_timeout_ms});
            connector->set_statement_timeout(std::chrono::milliseconds{c.statement_timeout_ms});
            agent.attach(std::move(connector));
            agent.set_check_after_idle(std::chrono::milliseconds{c.check_after_idle_ms});
        }

        void attach(std::pmr::memory_resource* resource,
                    const connector_factories_t& factories,
                    federation::backend_agent_t& agent,
                    const config::ChConnectionDesc& c) {
            ch::connect_params params;
            params.host = c.host;
            params.port = port_of(resource, backend_type_t::ClickHouse, c.alias, c.port).value();
            params.username = c.username;
            params.password = c.password;
            params.database = c.database;
            params.table = c.table;
            auto connector = factories.clickhouse(resource, std::move(params), c.alias);
            connector->set_connect_timeout(std::chrono::milliseconds{c.connect_timeout_ms});
            connector->set_statement_timeout(std::chrono::milliseconds{c.statement_timeout_ms});
            agent.attach(std::move(connector));
            agent.set_check_after_idle(std::chrono::milliseconds{c.check_after_idle_ms});
        }

        std::string schema_of(const config::MysqlConnectionDesc&) { return {}; }
        std::string schema_of(const config::PgConnectionDesc& c) { return c.schema; }
        std::string schema_of(const config::ChConnectionDesc&) { return {}; }

        template<typename Fn>
        core::error_t for_each_backend(const config::ConnectionsConfig& connections, Fn&& fn) {
            if (auto err = fn(backend_type_t::MySQL, connections.mysql); err.contains_error()) {
                return err;
            }
            if (auto err = fn(backend_type_t::PostgreSQL, connections.postgresql); err.contains_error()) {
                return err;
            }
            return fn(backend_type_t::ClickHouse, connections.clickhouse);
        }
    } // namespace

    std::size_t backends_threads(std::size_t configured, const config::ConnectionsConfig& connections) {
        const std::size_t total = opened_connections(connections.mysql) + opened_connections(connections.postgresql) +
                                  opened_connections(connections.clickhouse);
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

        // The configuration is checked before any connection is opened: a descriptor the
        // connector can never accept is the one error that aborts startup.
        if (auto error = for_each_backend(connections,
                                          [this, &log](backend_type_t kind, const auto& entries) -> core::error_t {
                                              for (const auto& c : entries) {
                                                  if (auto err = descriptor_error(resource_, kind, c);
                                                      err.contains_error()) {
                                                      log->error("{}", err.what.c_str());
                                                      return err;
                                                  }
                                              }
                                              return core::error_t::no_error();
                                          });
            error.contains_error()) {
            return error;
        }

        // Two aliases targeting the same physical backend (same backend_key_t after port
        // normalization) must share credentials and pool-level knobs; check before opening any
        // connection so a typo fails startup immediately without burning connection retries.
        struct shared_settings_t {
            std::string alias;
            std::string password;
            std::int32_t idle_timeout_ms;
            std::int32_t check_after_idle_ms;
            std::int32_t connect_backoff_ms;
        };
        std::map<federation::backend_key_t, shared_settings_t> seen_by_key;
        if (auto error = for_each_backend(
                connections,
                [this, &log, &seen_by_key](backend_type_t kind, const auto& entries) -> core::error_t {
                    for (const auto& c : entries) {
                        const auto port = port_of(resource_, kind, c.alias, c.port).value(); // checked above
                        const federation::backend_key_t key{kind, c.host, std::to_string(port), c.username, c.database};
                        auto [it, inserted] = seen_by_key.try_emplace(key,
                                                                      shared_settings_t{c.alias,
                                                                                        c.password,
                                                                                        c.idle_timeout_ms,
                                                                                        c.check_after_idle_ms,
                                                                                        c.connect_backoff_ms});
                        if (inserted) {
                            continue;
                        }
                        const auto& seen = it->second;
                        if (seen.password != c.password) {
                            const std::string what = "Invalid connection '" + c.alias +
                                                     "': it targets the same backend as connection '" + seen.alias +
                                                     "' but with a different password";
                            log->error("{}", what);
                            return core::error_t(core::error_code_t::invalid_parameter,
                                                 std::pmr::string{what.c_str(), resource_});
                        }
                        if (seen.idle_timeout_ms != c.idle_timeout_ms ||
                            seen.check_after_idle_ms != c.check_after_idle_ms ||
                            seen.connect_backoff_ms != c.connect_backoff_ms) {
                            const std::string what = "Invalid connection '" + c.alias +
                                                     "': it targets the same backend as connection '" + seen.alias +
                                                     "' but with different pool settings (idle_timeout_ms / "
                                                     "check_after_idle_ms / connect_backoff_ms)";
                            log->error("{}", what);
                            return core::error_t(core::error_code_t::invalid_parameter,
                                                 std::pmr::string{what.c_str(), resource_});
                        }
                    }
                    return core::error_t::no_error();
                });
            error.contains_error()) {
            return error;
        }

        // Backends may accept connections a moment after their container is reported healthy:
        // opening one retries per service.connection_retry.
        const auto retry_delay = std::chrono::milliseconds(std::max(0, retry.delay_ms));
        auto sleep_for = [](std::chrono::milliseconds delay) { std::this_thread::sleep_for(delay); };
        auto* scheduler = options_.runtime->backends_scheduler();

        // One configured connection while the module opens: its agents and discovery wait here
        // until every pool is frozen; only then are the actors spawned.
        struct opened_t {
            explicit opened_t(std::pmr::memory_resource* resource)
                : tables(resource) {}
            std::string alias;
            federation::backend_key_t key;
            std::string schema;
            std::string table;
            std::vector<federation::backend_agent_ptr> agents;
            federation::discovered_tables_t tables;
            bool reached{false};
            bool unusable{false};
            std::int32_t checkout_timeout_ms{config::default_checkout_timeout_ms};
            std::int32_t connect_backoff_ms{config::default_connect_backoff_ms};
            std::int32_t idle_timeout_ms{config::default_idle_timeout_ms};
            std::size_t min_pool_size{0};
            backend_group_t* group{nullptr};
        };

        std::vector<opened_t> opened_connections;
        opened_connections.reserve(connections.mysql.size() + connections.postgresql.size() +
                                   connections.clickhouse.size());

        auto open_connection = [&](backend_type_t kind, const auto& c) -> core::error_t {
            opened_t entry{resource_};
            entry.alias = c.alias;
            const auto port = port_of(resource_, kind, c.alias, c.port).value(); // checked before
            entry.key = federation::backend_key_t{kind, c.host, std::to_string(port), c.username, c.database};
            entry.schema = schema_of(c);
            entry.table = c.table;
            entry.checkout_timeout_ms = c.checkout_timeout_ms;
            entry.connect_backoff_ms = c.connect_backoff_ms;
            entry.idle_timeout_ms = c.idle_timeout_ms;
            entry.min_pool_size = static_cast<std::size_t>(c.effective_min_pool_size());
            // The agents' label is the backend, not the alias: an agent of a shared pool serves
            // several connections and must not name any of them.
            const std::string backend_label = entry.key.label();

            auto make_agents = [&] {
                std::vector<federation::backend_agent_ptr> agents;
                for (int i = 0; i < c.pool_size; ++i) {
                    agents.push_back(actor_zeta::spawn<federation::backend_agent_t>(resource_, backend_label));
                    attach(resource_, options_.connectors, *agents.back(), c);
                }
                return agents;
            };
            // A MySQL / ClickHouse connection sees every database of its server; one configured `table:` is
            // that table of the configured database.
            const bool whole_server = kind != backend_type_t::PostgreSQL && c.table.empty();
            const qualified_name_t scope{core::connection_name_t{c.alias},
                                         core::dbname_t{whole_server ? std::string{} : c.database},
                                         core::schema_t{schema_of(c)},
                                         core::relname_t{c.table}};
            // The server answered that it cannot be written to (an agent's session_refused(): its
            // session's sql_mode holds NO_BACKSLASH_ESCAPES): the same answer comes on every attempt.
            bool unusable = false;
            // One attempt: open every connection of the pool, then discover the tables on the
            // first one, on this thread (the agents serve nobody yet).
            const bool reached = open_with_retry(
                log,
                backend_type_name(kind),
                c.alias,
                retry.max_attempts,
                retry_delay,
                [&]() -> std::optional<open_failure_t> {
                    entry.agents = make_agents();
                    // Open at least 1 agent for startup discovery, plus up to effective_min_pool_size().
                    // Remaining slots stay lazy until demand grows.
                    const std::size_t eager =
                        std::min<std::size_t>(entry.agents.size(), std::max<std::size_t>(1, entry.min_pool_size));
                    for (std::size_t i = 0; i < eager; ++i) {
                        if (auto failed = entry.agents[i]->connect(); failed.contains_error()) {
                            unusable = entry.agents[i]->session_refused();
                            return open_failure_t{
                                unusable ? open_failure_kind_t::unusable : open_failure_kind_t::unreachable,
                                core::error_t(failed.type, std::pmr::string{failed.what.c_str(), resource_})};
                        }
                    }
                    for (std::size_t i = eager; i < entry.agents.size(); ++i) {
                        entry.agents[i]->mark_lazy();
                    }
                    auto reply = entry.agents.front()->discover_now(scope);
                    if (reply.has_error()) {
                        unusable = entry.agents.front()->session_refused();
                        return open_failure_t{
                            unusable ? open_failure_kind_t::unusable : open_failure_kind_t::unreachable,
                            core::error_t(reply.error().type,
                                          std::pmr::string{
                                              ("schema discovery: " + std::string{reply.error().what.c_str()}).c_str(),
                                              resource_})};
                    }
                    entry.tables = std::move(reply.value());
                    return std::nullopt;
                },
                sleep_for);
            entry.unusable = unusable;
            entry.reached = reached;
            if (!unusable && !reached) {
                // Kept in the map with agents that connect on their first statement: a statement of
                // the connection fails there while the backend stays away.
                entry.agents = make_agents();
                for (auto& agent : entry.agents) {
                    agent->mark_lazy();
                }
            }
            opened_connections.push_back(std::move(entry));
            return core::error_t::no_error();
        };

        if (auto failed = for_each_backend(connections,
                                           [&](backend_type_t kind, const auto& entries) -> core::error_t {
                                               for (const auto& c : entries) {
                                                   if (auto err = open_connection(kind, c); err.contains_error()) {
                                                       return err;
                                                   }
                                               }
                                               return core::error_t::no_error();
                                           });
            failed.contains_error()) {
            return failed;
        }

        // Phase 1: freeze one pool per physical backend before any actor serves. Passwords and
        // shared pool settings for matching keys were already verified above.
        std::map<federation::backend_key_t, backend_group_t*> group_by_key;
        for (auto& entry : opened_connections) {
            if (entry.unusable) {
                continue;
            }
            auto& group = group_by_key[entry.key];
            if (group == nullptr) {
                auto owned = std::make_unique<backend_group_t>(resource_, entry.key, scheduler);
                owned->pool_.set_unreachable_interval(std::chrono::milliseconds{entry.connect_backoff_ms});
                owned->pool_.set_idle_timeout(std::chrono::milliseconds{entry.idle_timeout_ms});
                group = owned.get();
                groups_.push_back(std::move(owned));
            }
            group->pool_.add_agents(std::move(entry.agents), entry.min_pool_size);
            group->aliases_.push_back(entry.alias);
            entry.group = group;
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

        // Phase 2: the actors, over pools no longer changing.
        for (auto& entry : opened_connections) {
            if (entry.unusable) {
                // Left out: no actor and no address in the engine's map (a statement naming the
                // connection is refused there, `undefined_object`), not among the sessions'
                // connections; kept in discovered() undiscovered, so the registration keeps its
                // catalog rows as they are.
                discovered_.push_back(
                    catalog::connection_discovery_t{catalog::configured_connection_t{entry.alias,
                                                                                     entry.key.dialect,
                                                                                     entry.key.database,
                                                                                     entry.schema,
                                                                                     entry.table,
                                                                                     nullptr},
                                                    false,
                                                    federation::discovered_tables_t{resource_}});
                continue;
            }
            auto actor = actor_zeta::spawn<federation::connection_actor_t>(
                resource_,
                federation::connection_t{entry.alias, entry.key.dialect},
                registration_session_,
                entry.group->pool_);
            actor->set_checkout_timeout(std::chrono::milliseconds{entry.checkout_timeout_ms});
            if (actor->construction_error().contains_error()) {
                return core::error_t(actor->construction_error().type,
                                     std::pmr::string{actor->construction_error().what, resource_});
            }
            auto* raw = actor.get();
            entry.group->actors_.push_back(std::move(actor));
            discovered_.push_back(catalog::connection_discovery_t{catalog::configured_connection_t{entry.alias,
                                                                                                   entry.key.dialect,
                                                                                                   entry.key.database,
                                                                                                   entry.schema,
                                                                                                   entry.table,
                                                                                                   raw},
                                                                  entry.reached,
                                                                  std::move(entry.tables)});
        }
        addresses_.clear();
        for (const auto& discovery : discovered_) {
            if (discovery.connection.actor != nullptr) {
                addresses_.push_back(discovery.connection.actor->backend_address());
            }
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

    federation::connection_actor_t* remote_backends_t::actor(std::string_view alias) const noexcept {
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
