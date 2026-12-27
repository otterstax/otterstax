// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "otterbrix/backend_type.hpp"
#include "otterbrix/federation/metadata.hpp"
#include "otterbrix/federation/reachability.hpp"

#include <actor-zeta/detail/future.hpp>
#include <actor-zeta/detail/memory.hpp>
#include <actor-zeta/scheduler/sharing_scheduler.hpp>
#include <components/base/collection_full_name.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>
#include <core/date/time_zone.hpp>
#include <core/result_wrapper.hpp>

#include <chrono>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace otterstax::backends {
    using components::catalog::oid_t;

    class backend_actor_t;
    class stream_window_t;

    struct alias_t {
        std::string name;
        backend_type_t kind{backend_type_t::PostgreSQL};
    };

    struct registered_column_t {
        oid_t attoid{components::catalog::INVALID_OID};
        std::string name;
        components::types::complex_logical_type type{components::types::logical_type::NA};
        std::string remote;
        std::string remote_type{};
        std::optional<std::uint64_t> added_by{};
        std::optional<std::uint64_t> dropped_by{};
    };

    struct registered_table_t {
        oid_t oid{components::catalog::INVALID_OID};
        qualified_name_t name;
        std::string container;
        std::string remote;
        std::vector<registered_column_t> columns;
    };

    struct statement_key_t {
        std::uint64_t transaction{0};
        std::uint64_t command{0};
        friend auto operator<=>(const statement_key_t&, const statement_key_t&) = default;
    };

    enum class write_kind_t : std::uint8_t
    {
        insert,
        update,
        delete_
    };

    struct write_answer_t {
        std::uint64_t count{0};
        std::uint64_t generated_id{0};
    };

    enum class transaction_step_t : std::uint8_t
    {
        begin,
        commit,
        rollback,
        unpin,
        savepoint,
        rollback_to_savepoint,
        release_savepoint
    };

    using rows_answer_t = core::result_wrapper_t<std::vector<components::vector::data_chunk_t>>;

    // Abstract physical session shared across ClickHouse, PostgreSQL, MySQL, and test fakes.
    class backend_session_t {
    public:
        using scheduler_t = actor_zeta::scheduler::sharing_scheduler;

        virtual ~backend_session_t() = default;

        virtual core::error_t connect() = 0;
        virtual void cancel() noexcept = 0;
        virtual void close_idle() noexcept = 0;
        virtual void mark_lazy() noexcept = 0;
        virtual bool is_open() const noexcept = 0;
        virtual bool is_connecting() const noexcept = 0;
        virtual bool session_refused() const noexcept = 0;
        virtual void set_reachability(federation::reachability_t* reachability) noexcept = 0;
        virtual void set_check_after_idle(std::chrono::milliseconds interval) noexcept = 0;

        virtual core::result_wrapper_t<federation::discovered_tables_t>
        discover_now(const qualified_name_t& scope) = 0;

        virtual actor_zeta::unique_future<rows_answer_t>
        send_read(scheduler_t* sched,
                  std::string sql,
                  std::vector<std::optional<std::string>> declared,
                  std::vector<components::types::complex_logical_type> target_types,
                  core::date::time_zone_t timezone,
                  bool as_answered,
                  std::uint64_t metadata,
                  backend_actor_t* waker) = 0;
        virtual actor_zeta::unique_future<void>
        send_stream_read(scheduler_t* sched,
                         std::string sql,
                         std::vector<std::optional<std::string>> declared,
                         std::vector<components::types::complex_logical_type> target_types,
                         core::date::time_zone_t timezone,
                         bool as_answered,
                         std::uint64_t metadata,
                         stream_window_t* window,
                         backend_actor_t* waker) = 0;
        virtual actor_zeta::unique_future<core::result_wrapper_t<write_answer_t>>
        send_write(scheduler_t* sched,
                   std::string sql,
                   write_kind_t kind,
                   bool strict_store,
                   qualified_name_t table,
                   backend_actor_t* waker) = 0;
        virtual actor_zeta::unique_future<core::error_t>
        send_step(scheduler_t* sched, transaction_step_t step, std::string savepoint, backend_actor_t* waker) = 0;
        virtual actor_zeta::unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
        send_discover(scheduler_t* sched, qualified_name_t scope, backend_actor_t* waker) = 0;
    };

    // Preserves the concrete Session sizeof/alignof when freeing through PMR.
    struct session_deleter_t {
        std::pmr::memory_resource* resource{nullptr};
        void (*destroy)(std::pmr::memory_resource*, backend_session_t*) noexcept = nullptr;

        void operator()(backend_session_t* ptr) const noexcept {
            if (ptr != nullptr && destroy != nullptr) {
                destroy(resource, ptr);
            }
        }
    };

    using session_ptr = std::unique_ptr<backend_session_t, session_deleter_t>;

    template<typename Session, typename... Args>
    [[nodiscard]] session_ptr make_session(std::pmr::memory_resource* resource, Args&&... args) {
        auto* raw = actor_zeta::pmr::allocate_ptr<Session>(resource, resource, std::forward<Args>(args)...);
        return session_ptr{raw,
                           session_deleter_t{resource,
                                             [](std::pmr::memory_resource* res, backend_session_t* base) noexcept {
                                                 actor_zeta::pmr::deallocate_ptr(res, static_cast<Session*>(base));
                                             }}};
    }
} // namespace otterstax::backends