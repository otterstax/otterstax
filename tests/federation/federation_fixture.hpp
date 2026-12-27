// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

// A real otterbrix engine opened with OtterStax's backend actors in a temporary
// directory: one actor per connection over a backend_pool_t on a test scheduler, each
// session backed by a fake connector answering from a fake server.

#include "backends/common/backend_actor.hpp"
#include "backends/common/backend_pool.hpp"
#include "catalog/registration.hpp"
#include "tests/mock/fake_backend.hpp"

#include <actor-zeta/scheduler/sharing_scheduler.hpp>
#include <actor-zeta/spawn.hpp>
#include <catch2/catch_test_macros.hpp>
#include <components/cursor/cursor.hpp>
#include <components/session/session.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <integration/cpp/base_spaces.hpp>

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace fedtest {
    namespace fed = otterstax::federation;
    namespace bk = otterstax::backends;
    namespace cat = otterstax::catalog;
    using components::types::complex_logical_type;
    using components::types::logical_type;

    using namespace fakebackend;

    class engine_t final : public otterbrix::base_otterbrix_t {
    public:
        explicit engine_t(host_ptr host)
            : otterbrix::base_otterbrix_t(std::move(host)) {}
    };

    struct connection_spec_t {
        std::string name;
        backend_type_t kind;
        std::string database;
        std::string schema;
        int pool_size{2};
        std::string table{};
    };

    class fed_stack_t {
    public:
        explicit fed_stack_t(std::vector<connection_spec_t> specs)
            : specs_(std::move(specs))
            , dir_(std::filesystem::temp_directory_path() /
                   ("otterstax_federation_" + std::to_string(::getpid()) + "_" + std::to_string(next_dir())))
            , registration_session_(components::session::session_id_t::generate_uid()) {
            std::filesystem::remove_all(dir_);
            std::filesystem::create_directories(dir_);
            for (const auto& spec : specs_) {
                backends_.push_back(std::make_unique<fake_backend_t>(spec.kind));
            }
        }
        ~fed_stack_t() {
            close();
            std::error_code ignored;
            std::filesystem::remove_all(dir_, ignored);
        }

        fake_backend_t& backend(const std::string& name) { return *backends_[index(name)]; }
        bk::backend_actor_t& actor(const std::string& name) { return *actors_.at(index(name)); }

        std::vector<cat::configured_connection_t> connections() {
            std::vector<cat::configured_connection_t> out;
            for (std::size_t i = 0; i < specs_.size(); ++i) {
                out.push_back(cat::configured_connection_t{specs_[i].name,
                                                           specs_[i].kind,
                                                           specs_[i].database,
                                                           specs_[i].schema,
                                                           specs_[i].table,
                                                           i < actors_.size() ? actors_[i] : nullptr});
            }
            return out;
        }

        void open(std::optional<std::set<std::string>> reachable = std::nullopt) {
            pool_ = std::make_unique<actor_zeta::scheduler::sharing_scheduler>(4, 1000);
            pool_->start();
            int number = 0;
            for (std::size_t i = 0; i < specs_.size(); ++i) {
                const auto& spec = specs_[i];
                const bool connect_now = !reachable || reachable->contains(spec.name);
                bk::backend_key_t key{spec.kind, spec.name, "", "", spec.database};
                auto group = std::make_unique<bk::backend_group_t>(&resource_, std::move(key), pool_.get());
                std::vector<bk::session_ptr> sessions;
                for (int a = 0; a < spec.pool_size; ++a) {
                    bk::session_ptr session;
                    switch (spec.kind) {
                        case backend_type_t::PostgreSQL:
                            session = fake_pg_session(&resource_, spec.name, *backends_[i], ++number, &group->pool_.casts());
                            break;
                        case backend_type_t::MySQL:
                            session =
                                fake_mysql_session(&resource_, spec.name, *backends_[i], ++number, &group->pool_.casts());
                            break;
                        case backend_type_t::ClickHouse:
                            session = fake_ch_session(&resource_, spec.name, *backends_[i], ++number, &group->pool_.casts());
                            break;
                    }
                    if (connect_now) {
                        REQUIRE_FALSE(session->connect().contains_error());
                    }
                    sessions.push_back(std::move(session));
                }
                group->pool_.add_sessions(std::move(sessions));
                auto a = actor_zeta::spawn<bk::backend_actor_t>(&resource_,
                                                                bk::alias_t{spec.name, spec.kind},
                                                                registration_session_,
                                                                group->pool_);
                REQUIRE_FALSE(a->construction_error().contains_error());
                bk::backend_actor_t* actor_ptr = a.get();
                group->actors_.push_back(std::move(a));
                groups_.push_back(std::move(group));
                actors_.push_back(actor_ptr);
                addresses_.push_back(actor_ptr->backend_address());
            }
            for (auto* a : actors_) {
                a->set_peers(actors_);
            }
            std::vector<cat::connection_discovery_t> discoveries;
            for (const auto& connection : connections()) {
                cat::connection_discovery_t discovery{connection, false, fed::discovered_tables_t{&resource_}};
                if (!reachable || reachable->contains(connection.name)) {
                    discovery.discovered = true;
                    discovery.tables = backend(connection.name)
                                           .discover(qualified_name_t{core::connection_name_t{connection.name},
                                                                      core::dbname_t{connection.database},
                                                                      core::schema_t{connection.schema},
                                                                      core::relname_t{connection.table}});
                }
                discoveries.push_back(std::move(discovery));
            }
            auto config = configuration::config::create_config(dir_);
            config.log.level = log_t::level::warn;
            auto opened = engine_t::open(config, components::planner::primitives_t{addresses_});
            REQUIRE_FALSE(opened.has_error());
            engine_.emplace(std::move(opened.value()));
            cat::engine_calls_t calls{[this](const components::session::session_id_t& session, const std::string& sql) {
                                          return engine_->dispatcher()->execute_sql(session, sql);
                                      },
                                      [this](const components::session::session_id_t& session,
                                             components::logical_plan::execution_plan_t plan) {
                                          return engine_->dispatcher()->execute_plan(session, std::move(plan));
                                      }};
            auto registered = cat::register_connections(&resource_, calls, registration_session_, discoveries);
            INFO(std::string{registered.what});
            REQUIRE_FALSE(registered.contains_error());
            ok("SET search_path = 'main.public';");
        }

        void close() {
            engine_.reset();
            for (auto* a : actors_) {
                a->set_peers({});
            }
            for (auto& group : groups_) {
                group->pool_.cancel_all();
            }
            if (pool_) {
                pool_->stop();
            }
            actors_.clear();
            groups_.clear();
            addresses_.clear();
            pool_.reset();
        }

        void reopen(std::optional<std::set<std::string>> reachable = std::nullopt) {
            close();
            open(std::move(reachable));
        }

        components::cursor::cursor_t_ptr sql(const std::string& text) { return sql(session_, text); }
        components::cursor::cursor_t_ptr sql(const components::session::session_id_t& session,
                                             const std::string& text) {
            return engine_->dispatcher()->execute_sql(session, text);
        }
        components::cursor::cursor_t_ptr ok(const std::string& text) {
            auto cursor = sql(text);
            INFO(text << " -> " << (cursor->is_error() ? std::string{cursor->get_error().what} : std::string{"ok"}));
            REQUIRE(cursor->is_success());
            return cursor;
        }
        core::error_t refused(const std::string& text) {
            auto cursor = sql(text);
            INFO(text);
            REQUIRE(cursor->is_error());
            return cursor->get_error();
        }

        otterbrix::wrapper_dispatcher_t* dispatcher() { return engine_->dispatcher(); }
        std::pmr::memory_resource* resource() { return &resource_; }
        const components::session::session_id_t& session() const { return session_; }
        const components::session::session_id_t& registration_session() const { return registration_session_; }

    private:
        static int next_dir() {
            static int counter = 0;
            return ++counter;
        }
        std::size_t index(const std::string& name) const {
            for (std::size_t i = 0; i < specs_.size(); ++i) {
                if (specs_[i].name == name) {
                    return i;
                }
            }
            FAIL("no fake backend " << name);
            return 0;
        }

        std::vector<connection_spec_t> specs_;
        std::filesystem::path dir_;
        std::pmr::synchronized_pool_resource resource_;
        std::vector<std::unique_ptr<fake_backend_t>> backends_;
        components::session::session_id_t registration_session_;
        std::unique_ptr<actor_zeta::scheduler::sharing_scheduler> pool_;
        std::vector<std::unique_ptr<bk::backend_group_t>> groups_;
        std::vector<bk::backend_actor_t*> actors_;
        std::vector<components::planner::backend_address_t> addresses_;
        std::optional<engine_t> engine_;
        components::session::session_id_t session_;
    };

    inline std::vector<std::string> rows_of(const components::cursor::cursor_t_ptr& cursor) {
        std::vector<std::string> out;
        for (const auto& chunk : cursor->chunks()) {
            for (std::uint64_t r = 0; r < chunk.size(); ++r) {
                std::string line;
                for (std::uint64_t c = 0; c < chunk.column_count(); ++c) {
                    if (c) {
                        line += "|";
                    }
                    const auto& v = chunk.data[c];
                    if (v.is_null(r)) {
                        line += "null";
                        continue;
                    }
                    switch (v.type().type()) {
                        case logical_type::BIGINT:
                            line += std::to_string(v.get_value<std::int64_t>(r));
                            break;
                        case logical_type::INTEGER:
                            line += std::to_string(v.get_value<std::int32_t>(r));
                            break;
                        case logical_type::UBIGINT:
                            line += std::to_string(v.get_value<std::uint64_t>(r));
                            break;
                        case logical_type::DOUBLE:
                            line += std::to_string(v.get_value<double>(r));
                            break;
                        case logical_type::TEXT:
                            line += std::string{v.get_value<std::string_view>(r)};
                            break;
                        default:
                            line += "?";
                    }
                }
                out.push_back(std::move(line));
            }
        }
        return out;
    }

    inline std::vector<std::string> starting_with(const std::vector<std::string>& log, const std::string& prefix) {
        std::vector<std::string> out;
        for (const auto& line : log) {
            if (line.rfind(prefix, 0) == 0) {
                out.push_back(line);
            }
        }
        return out;
    }
} // namespace fedtest
