// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_actor.hpp"
#include "backends/common/backend_session.hpp"
#include "backends/common/stream_window.hpp"
#include "otterbrix/backend_type.hpp"
#include "otterbrix/federation/reachability.hpp"

#include <actor-zeta/detail/future.hpp>
#include <actor-zeta/scheduler/sharing_scheduler.hpp>
#include <components/casts/cast_registry.hpp>
#include <components/session/session.hpp>
#include <core/result_wrapper.hpp>

#include <atomic>
#include <chrono>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::backends {
    enum class slot_id_t : std::size_t
    {
    };

    struct backend_key_t {
        backend_type_t dialect{backend_type_t::PostgreSQL};
        std::string host;
        std::string port;
        std::string username;
        std::string database;

        friend auto operator<=>(const backend_key_t&, const backend_key_t&) = default;

        [[nodiscard]] std::string label() const {
            return std::string{backend_type_name(dialect)} + " backend " + host + ":" + port + "/" + database + " as " +
                   username;
        }
    };

    struct lease_request_t {
        backend_actor_t* owner{nullptr};
        std::optional<std::uint64_t> transaction;
        components::session::session_id_t session;
        bool ending{false};
        std::chrono::milliseconds timeout{0};
        std::string_view alias;
        std::optional<statement_key_t> statement;
    };

    // Passive mutex-protected pool of physical backend sessions shared by aliases of one backend.
    // Pool-initiated wakes run under mutex_; session wakes rely on stop_backends() completing before actor destruction.
    class backend_pool_t final {
    public:
        using scheduler_t = actor_zeta::scheduler::sharing_scheduler;
        using unique_future = actor_zeta::unique_future<core::result_wrapper_t<slot_id_t>>;

        backend_pool_t(std::pmr::memory_resource* resource, backend_key_t key, scheduler_t* scheduler);
        backend_pool_t(const backend_pool_t&) = delete;
        backend_pool_t& operator=(const backend_pool_t&) = delete;
        ~backend_pool_t();

        void add_sessions(std::vector<session_ptr> sessions, std::optional<std::size_t> min_contribution = std::nullopt);
        void add_owner(backend_actor_t* owner);
        void drop_owner(backend_actor_t* owner);

        [[nodiscard]] std::pmr::memory_resource* resource() const noexcept { return resource_; }
        [[nodiscard]] const backend_key_t& key() const noexcept { return key_; }
        [[nodiscard]] const components::casts::cast_registry_t& casts() const noexcept { return casts_; }

        [[nodiscard]] std::size_t size() const noexcept;
        [[nodiscard]] std::size_t min_size() const noexcept;
        [[nodiscard]] std::size_t open_count() const noexcept;
        [[nodiscard]] bool empty() const noexcept;
        [[nodiscard]] std::uint64_t metadata() const noexcept { return metadata_.load(std::memory_order_relaxed); }
        void bump_metadata() noexcept { metadata_.fetch_add(1, std::memory_order_relaxed); }
        void set_fetch_policy(fetch_mode_t mode, std::size_t window_size) noexcept;
        [[nodiscard]] fetch_mode_t fetch_mode() const noexcept { return fetch_mode_.load(std::memory_order_relaxed); }
        [[nodiscard]] std::size_t window_size() const noexcept { return window_size_.load(std::memory_order_relaxed); }
        void set_unreachable_interval(std::chrono::milliseconds interval) noexcept {
            reachability_.set_interval(interval);
        }
        void set_idle_timeout(std::chrono::milliseconds timeout) noexcept;
        [[nodiscard]] std::chrono::milliseconds idle_timeout() const noexcept;
        [[nodiscard]] bool has_idle_excess() const noexcept;

        std::size_t reap_idle(std::chrono::steady_clock::time_point now);
        unique_future acquire(const lease_request_t& request);
        void release(slot_id_t slot, bool unpin);
        [[nodiscard]] core::error_t alias_error(std::string_view alias, core::error_t error) const;

        actor_zeta::unique_future<rows_answer_t>
        read_on_slot(slot_id_t slot,
                     backend_actor_t* owner,
                     std::string sql,
                     std::vector<std::optional<std::string>> declared,
                     std::vector<components::types::complex_logical_type> target_types,
                     core::date::time_zone_t timezone,
                     bool as_answered,
                     std::uint64_t metadata);
        actor_zeta::unique_future<void>
        stream_read_on_slot(slot_id_t slot,
                            backend_actor_t* owner,
                            std::string sql,
                            std::vector<std::optional<std::string>> declared,
                            std::vector<components::types::complex_logical_type> target_types,
                            core::date::time_zone_t timezone,
                            bool as_answered,
                            std::uint64_t metadata,
                            stream_window_t* window);
        actor_zeta::unique_future<core::result_wrapper_t<write_answer_t>>
        write_on_slot(slot_id_t slot,
                      backend_actor_t* owner,
                      std::string sql,
                      write_kind_t kind,
                      bool strict_store,
                      qualified_name_t table);
        actor_zeta::unique_future<core::error_t>
        step_on_slot(slot_id_t slot, backend_actor_t* owner, transaction_step_t step, std::string savepoint);
        actor_zeta::unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
        discover_on_slot(slot_id_t slot, backend_actor_t* owner, qualified_name_t scope);

        [[nodiscard]] bool pinned(const backend_actor_t* owner, std::uint64_t transaction) const;
        [[nodiscard]] std::size_t pinned_by(const backend_actor_t* owner) const;
        [[nodiscard]] std::size_t waiting_by(const backend_actor_t* owner) const;
        [[nodiscard]] std::size_t waiting() const;

        void expire_waiters(std::chrono::steady_clock::time_point now);
        void cancel_waiters(backend_actor_t* owner, const components::session::session_id_t& session);
        void cancel_statement(backend_actor_t* owner, const statement_key_t& statement, const core::error_t& why);
        void register_stream_window(stream_window_t* w);
        void unregister_stream_window(stream_window_t* w) noexcept;
        void cancel_all() noexcept;

    private:
        static constexpr std::size_t slot_index(slot_id_t slot) noexcept { return static_cast<std::size_t>(slot); }

        [[nodiscard]] core::error_t make_error(core::error_code_t code, std::string_view what) const;
        // Immutable after startup: no lock.
        [[nodiscard]] backend_session_t* session(slot_id_t slot) const noexcept {
            return slots_[slot_index(slot)].session.get();
        }

        struct pin_t {
            const backend_actor_t* owner{nullptr};
            std::uint64_t transaction{0};
            friend bool operator==(const pin_t&, const pin_t&) = default;
            friend bool operator<(const pin_t& left, const pin_t& right) noexcept {
                if (left.owner != right.owner) {
                    return std::less<const backend_actor_t*>{}(left.owner, right.owner);
                }
                return left.transaction < right.transaction;
            }
        };

        struct slot_t {
            session_ptr session;
            bool busy{false};
            bool closing{false};
            std::optional<pin_t> pin;
            backend_actor_t* holder{nullptr};
            std::chrono::steady_clock::time_point idle_since{std::chrono::steady_clock::now()};
        };

        struct waiter_t {
            backend_actor_t* owner{nullptr};
            components::session::session_id_t session;
            std::optional<std::uint64_t> transaction;
            bool pin_on_grant{false};
            bool ending{false};
            std::optional<statement_key_t> statement;
            actor_zeta::promise<core::result_wrapper_t<slot_id_t>> promise;
            std::chrono::steady_clock::time_point deadline;
            std::chrono::milliseconds timeout{0};
            std::string alias;
        };

        [[nodiscard]] std::size_t open_count_locked() const noexcept;
        [[nodiscard]] std::optional<slot_id_t> free_locked() const noexcept;
        [[nodiscard]] std::optional<slot_id_t> pin_locked(const pin_t& pin) const noexcept;
        void serve_waiters_locked();

        std::pmr::memory_resource* resource_;
        backend_key_t key_;
        scheduler_t* scheduler_;
        components::casts::cast_registry_t casts_;
        std::atomic<std::uint64_t> metadata_{1};
        std::atomic<fetch_mode_t> fetch_mode_{fetch_mode_t::buffer};
        std::atomic<std::size_t> window_size_{4};
        federation::reachability_t reachability_;

        mutable std::mutex mutex_;
        std::size_t min_size_{0};
        std::chrono::milliseconds idle_timeout_{std::chrono::seconds{60}};
        std::vector<slot_t> slots_;
        std::map<pin_t, slot_id_t> pins_;
        std::deque<waiter_t> waiters_;
        std::set<const backend_actor_t*> owners_;
        std::set<stream_window_t*> active_windows_;
    };

    // Declaration order is the lifetime contract: pool_ outlives actors_.
    class backend_group_t final {
    public:
        using actor_ptr = std::unique_ptr<backend_actor_t, actor_zeta::pmr::deleter_t>;

        backend_group_t(std::pmr::memory_resource* resource,
                        backend_key_t key,
                        backend_pool_t::scheduler_t* scheduler)
            : pool_(resource, std::move(key), scheduler) {}
        backend_group_t(const backend_group_t&) = delete;
        backend_group_t& operator=(const backend_group_t&) = delete;

        backend_pool_t pool_;
        std::vector<actor_ptr> actors_;
        std::vector<std::string> aliases_;
    };
} // namespace otterstax::backends