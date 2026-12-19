// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "otterbrix/backend_type.hpp"
#include "otterbrix/federation/backend_agent.hpp"

#include <actor-zeta.hpp>
#include <actor-zeta/detail/future.hpp>
#include <actor-zeta/scheduler/sharing_scheduler.hpp>
#include <components/session/session.hpp>
#include <core/result_wrapper.hpp>

#include <atomic>
#include <chrono>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace otterstax::federation {
    class alias_actor_t;

    enum class slot_id_t : std::size_t
    {
    };

    // Physical backend identity. Password is excluded (credential, not identity); port is normalized
    // to the dialect default.
    struct backend_key_t {
        backend_type_t dialect{backend_type_t::PostgreSQL};
        std::string host;
        std::string port;
        std::string username;
        std::string database;

        friend auto operator<=>(const backend_key_t&, const backend_key_t&) = default;

        // "MySQL backend host:port/database" — never a password.
        [[nodiscard]] std::string label() const;
    };

    // One statement's reads across the connection actors (otterbrix tags every request of a
    // statement with the same transaction_id and command_id).
    struct statement_key_t {
        std::uint64_t transaction{0};
        std::uint64_t command{0};
        friend auto operator<=>(const statement_key_t&, const statement_key_t&) = default;
    };

    struct lease_request_t {
        alias_actor_t* owner{nullptr};
        std::optional<std::uint64_t> transaction;
        components::session::session_id_t session;
        bool ending{false};
        std::chrono::milliseconds timeout{0};
        std::string_view alias;
        std::optional<statement_key_t> statement;
    };

    // Physical connections of one backend, shared by all connection actors with the same
    // backend_key_t. Passive and mutex-protected (no I/O under the lock).
    // Lock order: pool mutex -> actor wake mutex (owner->wake() is called while mutex_ is held so
    // drop_owner() cannot free an owner between a grant/expiry and its wake).
    class backend_pool_t final {
    public:
        using scheduler_t = actor_zeta::scheduler::sharing_scheduler;
        using unique_future = actor_zeta::unique_future<core::result_wrapper_t<slot_id_t>>;

        backend_pool_t(std::pmr::memory_resource* resource, backend_key_t key, scheduler_t* scheduler);
        backend_pool_t(const backend_pool_t&) = delete;
        backend_pool_t& operator=(const backend_pool_t&) = delete;
        ~backend_pool_t();

        void add_agents(std::vector<backend_agent_ptr> agents,
                        std::optional<std::size_t> min_contribution = std::nullopt);
        void add_owner(alias_actor_t* owner);
        void drop_owner(alias_actor_t* owner);

        [[nodiscard]] std::pmr::memory_resource* resource() const noexcept { return resource_; }
        [[nodiscard]] const backend_key_t& key() const noexcept { return key_; }
        [[nodiscard]] std::size_t size() const noexcept;
        [[nodiscard]] std::size_t min_size() const noexcept;
        [[nodiscard]] std::size_t open_count() const noexcept;
        [[nodiscard]] bool empty() const noexcept;
        [[nodiscard]] std::uint64_t metadata() const noexcept { return metadata_.load(std::memory_order_relaxed); }
        void bump_metadata() noexcept { metadata_.fetch_add(1, std::memory_order_relaxed); }
        void set_unreachable_interval(std::chrono::milliseconds interval) noexcept {
            reachability_.set_interval(interval);
        }
        void set_idle_timeout(std::chrono::milliseconds timeout) noexcept;
        [[nodiscard]] std::chrono::milliseconds idle_timeout() const noexcept;
        [[nodiscard]] bool has_idle_excess() const noexcept;
        // Closes free, unpinned open slots above min_size_ that have been idle >= idle_timeout_.
        // Never closes the last open slot while another slot is connecting.
        std::size_t reap_idle(std::chrono::steady_clock::time_point now);

        // Leases a slot (the transaction's pinned slot, else a free one) or queues a waiter.
        // `request.ending`: transaction-ending step, only runs on the transaction's pinned slot.
        unique_future acquire(const lease_request_t& request);
        void release(slot_id_t slot, bool unpin);
        [[nodiscard]] core::error_t alias_error(std::string_view alias, core::error_t error) const;

        template<typename Method, typename... Args>
        auto send_on_slot(slot_id_t slot, alias_actor_t* owner, Method method, Args&&... args)
            -> std::invoke_result_t<Method, backend_agent_t*, std::decay_t<Args>..., alias_actor_t*> {
            auto* target = agent(slot);
            auto [needs_sched, future] =
                actor_zeta::send(target, method, std::forward<Args>(args)..., owner);
            if (needs_sched) {
                scheduler_->enqueue(target);
            }
            return future;
        }

        // Leases a slot, dispatches `method(args..., request.owner)` on the pool scheduler,
        // releases (and unpins when `request.ending`) the slot, and prefixes agent errors with the
        // dialect and alias.
        template<typename Method, typename... Args>
        auto execute(lease_request_t request,
                     Method method,
                     Args... args) -> std::invoke_result_t<Method, backend_agent_t*, Args..., alias_actor_t*> {
            auto slot = co_await acquire(request);
            if (slot.has_error()) {
                co_return slot.error();
            }
            auto future = send_on_slot(slot.value(), request.owner, method, std::move(args)...);
            auto result = co_await std::move(future);
            release(slot.value(), request.ending);
            if constexpr (std::is_same_v<decltype(result), core::error_t>) {
                if (result.contains_error()) {
                    co_return alias_error(request.alias, std::move(result));
                }
            } else {
                if (result.has_error()) {
                    co_return alias_error(request.alias, result.error());
                }
            }
            co_return std::move(result);
        }

        [[nodiscard]] bool pinned(const alias_actor_t* owner, std::uint64_t transaction) const;
        [[nodiscard]] std::size_t pinned_by(const alias_actor_t* owner) const;
        [[nodiscard]] std::size_t waiting_by(const alias_actor_t* owner) const;
        [[nodiscard]] std::size_t waiting() const;

        // Expires waiters past deadline (waiters for their own transaction's pinned slot never expire).
        void expire_waiters(std::chrono::steady_clock::time_point now);
        // Cancels `owner`'s non-ending waiters of `session` with connection_closed.
        void cancel_waiters(alias_actor_t* owner, const components::session::session_id_t& session);
        // Cancels `owner`'s waiters of `statement` with `why`.
        void cancel_statement(alias_actor_t* owner, const statement_key_t& statement, const core::error_t& why);
        void cancel_all() noexcept;

    private:
        friend struct backend_pool_test_access_t;

        [[nodiscard]] backend_agent_t* agent(slot_id_t slot) const noexcept;

        struct pin_t {
            const alias_actor_t* owner{nullptr};
            std::uint64_t transaction{0};
            friend bool operator==(const pin_t&, const pin_t&) = default;
            friend bool operator<(const pin_t& left, const pin_t& right) noexcept {
                if (left.owner != right.owner) {
                    return std::less<const alias_actor_t*>{}(left.owner, right.owner);
                }
                return left.transaction < right.transaction;
            }
        };
        struct slot_t {
            backend_agent_ptr agent;
            bool busy{false};
            bool closing{false};
            std::optional<pin_t> pin;
            // The owner the slot is leased to while busy (pinned or not): drop_owner frees it.
            alias_actor_t* holder{nullptr};
            std::chrono::steady_clock::time_point idle_since{std::chrono::steady_clock::now()};
        };
        struct waiter_t {
            alias_actor_t* owner{nullptr};
            components::session::session_id_t session;
            std::optional<std::uint64_t> transaction;
            // The transaction is not pinned yet: the slot a grant gives it is pinned then.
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
        std::atomic<std::uint64_t> metadata_{1};
        // Shared by every agent of the pool (set_reachability at add_agents); the agents read and
        // write it on their pool threads. The pool owns it, so it outlives them.
        reachability_t reachability_;

        mutable std::mutex mutex_;
        std::size_t min_size_{0};
        std::chrono::milliseconds idle_timeout_{std::chrono::seconds{60}};
        std::vector<slot_t> slots_;
        std::map<pin_t, slot_id_t> pins_;
        std::deque<waiter_t> waiters_;
        std::set<const alias_actor_t*> owners_;
    };
} // namespace otterstax::federation
