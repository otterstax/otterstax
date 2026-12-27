// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

// Drives one dialect backend session over a test connector factory without an engine or actor.

#include "backends/clickhouse/session.hpp"
#include "backends/mysql/session.hpp"
#include "backends/postgresql/session.hpp"
#include "test_helpers.hpp"

#include <actor-zeta/scheduler/sharing_scheduler.hpp>
#include <actor-zeta/spawn.hpp>
#include <catch2/catch_all.hpp>
#include <components/casts/default_casts.hpp>

#include <memory>
#include <memory_resource>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace otterstax::test {
    class agent_driver_t {
    public:
        using rows_t = core::result_wrapper_t<std::vector<components::vector::data_chunk_t>>;
        using pg_ptr = std::unique_ptr<backends::postgresql::pg_session_t, actor_zeta::pmr::deleter_t>;
        using mysql_ptr = std::unique_ptr<backends::mysql::mysql_session_t, actor_zeta::pmr::deleter_t>;
        using ch_ptr = std::unique_ptr<backends::clickhouse::clickhouse_session_t, actor_zeta::pmr::deleter_t>;

        agent_driver_t(mysql::connector_factory factory, std::string alias = "1")
            : agent_driver_t(std::move(alias)) {
            auto session = actor_zeta::spawn<backends::mysql::mysql_session_t>(&resource_, alias_, &casts_);
            session->attach(factory(&resource_, session->io(), boost::mysql::connect_params{}, alias_));
            session_.emplace<mysql_ptr>(std::move(session));
            open();
        }
        agent_driver_t(pg::connector_factory factory, std::string alias = "1")
            : agent_driver_t(std::move(alias)) {
            auto connector = factory(&resource_, pg::connect_params{}, alias_);
            auto session = actor_zeta::spawn<backends::postgresql::pg_session_t>(&resource_,
                                                                                 alias_,
                                                                                 std::move(connector),
                                                                                 &casts_);
            session_.emplace<pg_ptr>(std::move(session));
            open();
        }
        agent_driver_t(ch::connector_factory factory, std::string alias = "1")
            : agent_driver_t(std::move(alias)) {
            auto connector = factory(&resource_, ch::connect_params{}, alias_);
            auto session = actor_zeta::spawn<backends::clickhouse::clickhouse_session_t>(&resource_,
                                                                                         alias_,
                                                                                         std::move(connector),
                                                                                         &casts_);
            session_.emplace<ch_ptr>(std::move(session));
            open();
        }
        agent_driver_t(const agent_driver_t&) = delete;
        agent_driver_t& operator=(const agent_driver_t&) = delete;
        ~agent_driver_t() {
            std::visit(
                [](auto& s) {
                    if constexpr (!std::is_same_v<std::decay_t<decltype(s)>, std::monostate>) {
                        if (s) {
                            s->cancel();
                        }
                    }
                },
                session_);
            pool_.stop();
        }

        std::pmr::memory_resource* resource() noexcept { return &resource_; }

        template<typename T>
        static T wait(actor_zeta::unique_future<T> future) {
            REQUIRE(poll_until_ready(future, std::chrono::seconds(60)));
            return std::move(future).take_ready();
        }

        rows_t read(std::string sql, std::vector<std::optional<std::string>> declared = {}) {
            return std::visit(
                [&](auto& s) -> rows_t {
                    using T = std::decay_t<decltype(s)>;
                    if constexpr (std::is_same_v<T, pg_ptr>) {
                        return send_wait(s.get(),
                                         &backends::postgresql::pg_session_t::read,
                                         std::move(sql),
                                         std::vector<components::types::complex_logical_type>{},
                                         core::date::time_zone_t{},
                                         true,
                                         std::uint64_t{1});
                    } else if constexpr (std::is_same_v<T, mysql_ptr>) {
                        return send_wait(s.get(),
                                         &backends::mysql::mysql_session_t::read,
                                         std::move(sql),
                                         std::vector<components::types::complex_logical_type>{},
                                         core::date::time_zone_t{},
                                         true);
                    } else if constexpr (std::is_same_v<T, ch_ptr>) {
                        return send_wait(s.get(),
                                         &backends::clickhouse::clickhouse_session_t::read,
                                         std::move(sql),
                                         std::move(declared),
                                         std::vector<components::types::complex_logical_type>{},
                                         core::date::time_zone_t{},
                                         true);
                    } else {
                        return rows_t{core::error_t{core::error_code_t::internal_error,
                                                    std::pmr::string{"no backend session", &resource_}}};
                    }
                },
                session_);
        }

        core::result_wrapper_t<backends::write_answer_t> write(std::string sql, backends::write_kind_t kind) {
            return std::visit(
                [&](auto& s) -> core::result_wrapper_t<backends::write_answer_t> {
                    using T = std::decay_t<decltype(s)>;
                    if constexpr (std::is_same_v<T, pg_ptr>) {
                        return send_wait(s.get(), &backends::postgresql::pg_session_t::write, std::move(sql));
                    } else if constexpr (std::is_same_v<T, mysql_ptr>) {
                        return send_wait(s.get(), &backends::mysql::mysql_session_t::write, std::move(sql), kind, false);
                    } else if constexpr (std::is_same_v<T, ch_ptr>) {
                        return send_wait(s.get(),
                                         &backends::clickhouse::clickhouse_session_t::write,
                                         std::move(sql),
                                         kind,
                                         qualified_name_t{});
                    } else {
                        return core::error_t{core::error_code_t::internal_error,
                                             std::pmr::string{"no backend session", &resource_}};
                    }
                },
                session_);
        }

        core::result_wrapper_t<federation::discovered_tables_t> discover(qualified_name_t scope) {
            return std::visit(
                [&](auto& s) -> core::result_wrapper_t<federation::discovered_tables_t> {
                    using T = std::decay_t<decltype(s)>;
                    if constexpr (std::is_same_v<T, pg_ptr>) {
                        return send_wait(s.get(), &backends::postgresql::pg_session_t::discover, std::move(scope));
                    } else if constexpr (std::is_same_v<T, mysql_ptr>) {
                        return send_wait(s.get(), &backends::mysql::mysql_session_t::discover, std::move(scope));
                    } else if constexpr (std::is_same_v<T, ch_ptr>) {
                        return send_wait(s.get(),
                                         &backends::clickhouse::clickhouse_session_t::discover,
                                         std::move(scope));
                    } else {
                        return core::error_t{core::error_code_t::internal_error,
                                             std::pmr::string{"no backend session", &resource_}};
                    }
                },
                session_);
        }

    private:
        explicit agent_driver_t(std::string alias)
            : alias_(std::move(alias))
            , casts_(&resource_)
            , pool_(2, 1000) {
            components::casts::register_default_casts(casts_);
            pool_.start();
        }
        template<typename Session, typename Method, typename... Args>
        auto send_wait(Session* target, Method method, Args&&... args) {
            auto [needs_sched, future] = actor_zeta::send(target,
                                                          method,
                                                          std::forward<Args>(args)...,
                                                          static_cast<backends::backend_actor_t*>(nullptr));
            if (needs_sched) {
                pool_.enqueue(target);
            }
            return wait(std::move(future));
        }
        void open() {
            auto opened = std::visit(
                [](auto& s) -> core::error_t {
                    if constexpr (!std::is_same_v<std::decay_t<decltype(s)>, std::monostate>) {
                        return s ? s->connect() : core::error_t::no_error();
                    } else {
                        return core::error_t::no_error();
                    }
                },
                session_);
            INFO(opened.what.c_str());
            REQUIRE_FALSE(opened.contains_error());
        }

        std::pmr::synchronized_pool_resource resource_{std::pmr::new_delete_resource()};
        std::string alias_;
        components::casts::cast_registry_t casts_;
        actor_zeta::scheduler::sharing_scheduler pool_;
        std::variant<std::monostate, pg_ptr, mysql_ptr, ch_ptr> session_;
    };
} // namespace otterstax::test
