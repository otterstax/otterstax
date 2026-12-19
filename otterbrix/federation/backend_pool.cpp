// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "otterbrix/federation/backend_pool.hpp"

#include "otterbrix/federation/alias_actor.hpp"
#include "utility/tracy_profiler.hpp"

#include <algorithm>
#include <cassert>
#include <iterator>
#include <string>
#include <utility>

namespace otterstax::federation {
    namespace {
        core::error_t make_error(std::pmr::memory_resource* resource, core::error_code_t code, std::string_view what) {
            return core::error_t(code, std::pmr::string{what.data(), what.size(), resource});
        }

        constexpr std::size_t slot_index(slot_id_t slot) noexcept { return static_cast<std::size_t>(slot); }
    } // namespace

    std::string backend_key_t::label() const {
        return std::string{backend_type_name(dialect)} + " backend " + host + ":" + port + "/" + database + " as " +
               username;
    }

    backend_pool_t::backend_pool_t(std::pmr::memory_resource* resource, backend_key_t key, scheduler_t* scheduler)
        : resource_(resource)
        , key_(std::move(key))
        , scheduler_(scheduler) {
        assert(resource_ != nullptr);
        assert(scheduler_ != nullptr);
    }

    backend_pool_t::~backend_pool_t() {
        std::lock_guard guard(mutex_);
        assert(owners_.empty() && "a connection actor outlived its backend pool");
        assert(waiters_.empty() && "a checkout waiter outlived its backend pool");
        assert(pins_.empty() && "a transaction pin outlived its backend pool");
        assert(std::none_of(slots_.begin(),
                            slots_.end(),
                            [](const slot_t& slot) { return slot.busy || slot.pin.has_value(); }) &&
               "a leased or pinned slot outlived its backend pool");
    }

    void backend_pool_t::add_agents(std::vector<backend_agent_ptr> agents,
                                    std::optional<std::size_t> min_contribution) {
        OTX_ZONE_N("backend_pool::add_agents");
        std::lock_guard guard(mutex_);
        const auto added = agents.size();
        const auto now = std::chrono::steady_clock::now();
        slots_.reserve(slots_.size() + added);
        for (auto& agent : agents) {
            agent->set_reachability(&reachability_);
            slots_.push_back(slot_t{std::move(agent), false, false, std::nullopt, nullptr, now});
        }
        min_size_ += min_contribution ? std::min(*min_contribution, added) : added;
    }

    void backend_pool_t::add_owner(alias_actor_t* owner) {
        std::lock_guard guard(mutex_);
        owners_.insert(owner);
    }

    void backend_pool_t::drop_owner(alias_actor_t* owner) {
        std::lock_guard guard(mutex_);
        for (auto& slot : slots_) {
            if (slot.holder == owner) {
                slot.holder = nullptr;
                slot.busy = false;
                slot.pin.reset();
            } else if (slot.pin && slot.pin->owner == owner) {
                slot.pin.reset();
            }
        }
        std::erase_if(pins_, [owner](const auto& entry) { return entry.first.owner == owner; });
        std::erase_if(waiters_, [owner](const waiter_t& waiter) { return waiter.owner == owner; });
        owners_.erase(owner);
    }

    std::size_t backend_pool_t::size() const noexcept {
        std::lock_guard guard(mutex_);
        return slots_.size();
    }

    std::size_t backend_pool_t::min_size() const noexcept {
        std::lock_guard guard(mutex_);
        return min_size_;
    }

    std::size_t backend_pool_t::open_count_locked() const noexcept {
        return static_cast<std::size_t>(std::count_if(slots_.begin(), slots_.end(), [](const slot_t& slot) {
            return slot.agent && slot.agent->is_open();
        }));
    }

    std::size_t backend_pool_t::open_count() const noexcept {
        std::lock_guard guard(mutex_);
        return open_count_locked();
    }

    void backend_pool_t::set_idle_timeout(std::chrono::milliseconds timeout) noexcept {
        std::lock_guard guard(mutex_);
        idle_timeout_ = timeout;
    }

    std::chrono::milliseconds backend_pool_t::idle_timeout() const noexcept {
        std::lock_guard guard(mutex_);
        return idle_timeout_;
    }

    bool backend_pool_t::has_idle_excess() const noexcept {
        std::lock_guard guard(mutex_);
        if (idle_timeout_.count() <= 0 || slots_.size() <= min_size_) {
            return false;
        }
        return open_count_locked() > min_size_;
    }

    std::size_t backend_pool_t::reap_idle(std::chrono::steady_clock::time_point now) {
        std::vector<std::size_t> to_close;
        {
            std::lock_guard guard(mutex_);
            if (idle_timeout_.count() <= 0) {
                return 0;
            }
            std::size_t open = 0;
            std::size_t connecting = 0;
            for (const auto& slot : slots_) {
                if (slot.agent) {
                    if (slot.agent->is_open()) {
                        ++open;
                    }
                    if (slot.agent->is_connecting()) {
                        ++connecting;
                    }
                }
            }
            if (open <= min_size_) {
                return 0;
            }
            for (std::size_t i = 0; i < slots_.size() && open > min_size_; ++i) {
                auto& slot = slots_[i];
                if (slot.busy || slot.closing || slot.pin || !slot.agent || !slot.agent->is_open()) {
                    continue;
                }
                if (connecting > 0 && open <= 1) {
                    break;
                }
                if ((now - slot.idle_since) >= idle_timeout_) {
                    slot.busy = true;
                    slot.closing = true;
                    to_close.push_back(i);
                    --open;
                }
            }
        }
        if (to_close.empty()) {
            return 0;
        }
        for (std::size_t idx : to_close) {
            slots_[idx].agent->close_idle();
        }
        {
            std::lock_guard guard(mutex_);
            const auto done_at = std::chrono::steady_clock::now();
            for (std::size_t idx : to_close) {
                slots_[idx].closing = false;
                slots_[idx].busy = false;
                slots_[idx].idle_since = done_at;
            }
            serve_waiters_locked();
        }
        return to_close.size();
    }

    bool backend_pool_t::empty() const noexcept {
        std::lock_guard guard(mutex_);
        return slots_.empty();
    }

    backend_agent_t* backend_pool_t::agent(slot_id_t slot) const noexcept {
        // Immutable after startup: no lock.
        return slots_[slot_index(slot)].agent.get();
    }

    core::error_t backend_pool_t::alias_error(std::string_view alias, core::error_t error) const {
        const std::string what = std::string{backend_type_name(key_.dialect)} + " connection '" + std::string{alias} +
                                 "': " + std::string{error.what.c_str()};
        return core::error_t{error.type, std::pmr::string{what, resource_}};
    }

    std::optional<slot_id_t> backend_pool_t::free_locked() const noexcept {
        // Prefer an already-open free slot so excess lazy slots stay closed under light load.
        std::optional<slot_id_t> lazy_fallback;
        for (std::size_t i = 0; i < slots_.size(); ++i) {
            if (!slots_[i].busy && !slots_[i].closing && !slots_[i].pin) {
                if (slots_[i].agent && slots_[i].agent->is_open()) {
                    return slot_id_t{i};
                }
                if (!lazy_fallback) {
                    lazy_fallback = slot_id_t{i};
                }
            }
        }
        return lazy_fallback;
    }

    std::optional<slot_id_t> backend_pool_t::pin_locked(const pin_t& pin) const noexcept {
        auto found = pins_.find(pin);
        return found == pins_.end() ? std::nullopt : std::optional<slot_id_t>{found->second};
    }

    backend_pool_t::unique_future backend_pool_t::acquire(const lease_request_t& request) {
        OTX_ZONE_N("backend_pool::acquire");
        auto* owner = request.owner;
        const auto transaction = request.transaction;
        const auto& session = request.session;
        const bool ending = request.ending;
        const auto timeout = request.timeout;
        const std::string_view alias = request.alias;
        const auto statement = request.statement;
        actor_zeta::promise<core::result_wrapper_t<slot_id_t>> promise(resource_);
        auto future = promise.get_future();
        std::lock_guard guard(mutex_);
        if (slots_.empty()) {
            promise.set_value(make_error(resource_,
                                         core::error_code_t::io_error,
                                         "connection \"" + std::string{alias} + "\" has no connection open"));
            return future;
        }
        if (transaction) {
            const pin_t pin{owner, *transaction};
            if (auto slot = pin_locked(pin)) {
                auto& target = slots_[slot_index(*slot)];
                if (!target.busy) {
                    target.busy = true;
                    target.holder = owner;
                    promise.set_value(*slot);
                } else {
                    waiters_.push_back(waiter_t{owner,
                                                session,
                                                transaction,
                                                false,
                                                ending,
                                                statement,
                                                std::move(promise),
                                                std::chrono::steady_clock::time_point::max(),
                                                timeout,
                                                std::string{alias}});
                }
                return future;
            }
            if (ending) {
                promise.set_value(
                    make_error(resource_, core::error_code_t::internal_error, "the transaction holds no connection"));
                return future;
            }
            if (auto slot = free_locked()) {
                auto& target = slots_[slot_index(*slot)];
                target.busy = true;
                target.pin = pin;
                target.holder = owner;
                pins_[pin] = *slot;
                promise.set_value(*slot);
                return future;
            }
            waiters_.push_back(waiter_t{owner,
                                        session,
                                        transaction,
                                        true,
                                        ending,
                                        statement,
                                        std::move(promise),
                                        std::chrono::steady_clock::now() + timeout,
                                        timeout,
                                        std::string{alias}});
            return future;
        }
        if (auto slot = free_locked()) {
            auto& target = slots_[slot_index(*slot)];
            target.busy = true;
            target.holder = owner;
            promise.set_value(*slot);
            return future;
        }
        waiters_.push_back(waiter_t{owner,
                                    session,
                                    std::nullopt,
                                    false,
                                    false,
                                    statement,
                                    std::move(promise),
                                    std::chrono::steady_clock::now() + timeout,
                                    timeout,
                                    std::string{alias}});
        return future;
    }

    void backend_pool_t::release(slot_id_t slot, bool unpin) {
        OTX_ZONE_N("backend_pool::release");
        std::lock_guard guard(mutex_);
        auto& target = slots_[slot_index(slot)];
        target.busy = false;
        target.holder = nullptr;
        target.idle_since = std::chrono::steady_clock::now();
        if (unpin && target.pin) {
            pins_.erase(*target.pin);
            target.pin.reset();
        }
        serve_waiters_locked();
    }

    void backend_pool_t::serve_waiters_locked() {
        for (auto it = waiters_.begin(); it != waiters_.end();) {
            std::optional<slot_id_t> slot;
            if (it->transaction) {
                const pin_t pin{it->owner, *it->transaction};
                if (auto pinned = pin_locked(pin)) {
                    if (!slots_[slot_index(*pinned)].busy) {
                        slot = pinned;
                    }
                } else if (it->pin_on_grant) {
                    if (auto free = free_locked()) {
                        slots_[slot_index(*free)].pin = pin;
                        pins_[pin] = *free;
                        slot = free;
                    }
                } else {
                    // The transaction ended while this statement waited for its pinned slot (an
                    // ending step took and unpinned it). Running it outside the transaction would
                    // be wrong; answer it, never leave it with no deadline and no serve path.
                    it->promise.set_value(
                        make_error(resource_,
                                   core::error_code_t::connection_closed,
                                   "the transaction ended while the statement waited for its connection"));
                    if (it->owner != nullptr) {
                        it->owner->wake();
                    }
                    it = waiters_.erase(it);
                    continue;
                }
            } else {
                slot = free_locked();
            }
            if (!slot) {
                ++it;
                continue;
            }
            auto& target = slots_[slot_index(*slot)];
            target.busy = true;
            target.holder = it->owner;
            it->promise.set_value(*slot);
            if (it->owner != nullptr) {
                it->owner->wake();
            }
            it = waiters_.erase(it);
        }
    }

    bool backend_pool_t::pinned(const alias_actor_t* owner, std::uint64_t transaction) const {
        std::lock_guard guard(mutex_);
        return pins_.contains(pin_t{owner, transaction});
    }

    std::size_t backend_pool_t::pinned_by(const alias_actor_t* owner) const {
        std::lock_guard guard(mutex_);
        return static_cast<std::size_t>(std::count_if(pins_.begin(), pins_.end(), [owner](const auto& entry) {
            return entry.first.owner == owner;
        }));
    }

    std::size_t backend_pool_t::waiting_by(const alias_actor_t* owner) const {
        std::lock_guard guard(mutex_);
        return static_cast<std::size_t>(
            std::count_if(waiters_.begin(), waiters_.end(), [owner](const waiter_t& waiter) {
                return waiter.owner == owner;
            }));
    }

    std::size_t backend_pool_t::waiting() const {
        std::lock_guard guard(mutex_);
        return waiters_.size();
    }

    void backend_pool_t::expire_waiters(std::chrono::steady_clock::time_point now) {
        OTX_ZONE_N("backend_pool::expire_waiters");
        std::lock_guard guard(mutex_);
        const std::size_t capacity = slots_.size();
        for (auto it = waiters_.begin(); it != waiters_.end();) {
            // A statement waiting for its own transaction's slot waits for the statement of the
            // transaction that holds it, however long: no other slot could take it, and an end of
            // the transaction given up would leave the slot pinned.
            const bool own_pin = it->transaction && pins_.contains(pin_t{it->owner, *it->transaction});
            if (it->deadline > now || own_pin) {
                ++it;
                continue;
            }
            const std::string what = "no free connection of \"" + it->alias + "\" within " +
                                     std::to_string(it->timeout.count()) + " ms (pool_size " +
                                     std::to_string(capacity) + ")";
            it->promise.set_value(make_error(resource_, core::error_code_t::io_error, what));
            if (it->owner != nullptr) {
                it->owner->wake();
            }
            it = waiters_.erase(it);
        }
    }

    void backend_pool_t::cancel_waiters(alias_actor_t* owner, const components::session::session_id_t& session) {
        OTX_ZONE_N("backend_pool::cancel_waiters");
        std::lock_guard guard(mutex_);
        for (auto it = waiters_.begin(); it != waiters_.end();) {
            if (it->owner != owner || it->session != session || it->ending) {
                ++it;
                continue;
            }
            it->promise.set_value(
                make_error(resource_, core::error_code_t::connection_closed, "the connection is closed"));
            if (it->owner != nullptr) {
                it->owner->wake();
            }
            it = waiters_.erase(it);
        }
    }

    void backend_pool_t::cancel_statement(alias_actor_t* owner,
                                          const statement_key_t& statement,
                                          const core::error_t& why) {
        OTX_ZONE_N("backend_pool::cancel_statement");
        std::lock_guard guard(mutex_);
        for (auto it = waiters_.begin(); it != waiters_.end();) {
            if (it->owner != owner || it->statement != statement) {
                ++it;
                continue;
            }
            it->promise.set_value(core::error_on(resource_, why));
            if (it->owner != nullptr) {
                it->owner->wake();
            }
            it = waiters_.erase(it);
        }
    }

    void backend_pool_t::cancel_all() noexcept {
        OTX_ZONE_N("backend_pool::cancel_all");
        std::lock_guard guard(mutex_);
        for (auto& slot : slots_) {
            slot.agent->cancel();
        }
    }
} // namespace otterstax::federation
