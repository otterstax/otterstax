// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/backend_pool.hpp"

#include "utility/tracy_profiler.hpp"

#include <components/casts/default_casts.hpp>

#include <algorithm>
#include <cassert>
#include <functional>
#include <utility>

namespace otterstax::backends {
    backend_pool_t::backend_pool_t(std::pmr::memory_resource* resource, backend_key_t key, scheduler_t* scheduler)
        : resource_(resource)
        , key_(std::move(key))
        , scheduler_(scheduler)
        , casts_(resource) {
        assert(resource_ != nullptr);
        assert(scheduler_ != nullptr);
        components::casts::register_default_casts(casts_);
    }

    backend_pool_t::~backend_pool_t() {
        std::lock_guard guard(mutex_);
        assert(owners_.empty() && "a backend actor outlived its backend pool");
        assert(waiters_.empty() && "a checkout waiter outlived its backend pool");
        assert(pins_.empty() && "a transaction pin outlived its backend pool");
        assert(active_windows_.empty() && "a stream window outlived its backend pool");
        assert(std::none_of(slots_.begin(),
                            slots_.end(),
                            [](const slot_t& slot) { return slot.busy || slot.pin.has_value(); }) &&
               "a leased or pinned slot outlived its backend pool");
    }

    void backend_pool_t::add_sessions(std::vector<session_ptr> sessions, std::optional<std::size_t> min_contribution) {
        OTX_ZONE_N("backend_pool::add_sessions");
        std::lock_guard guard(mutex_);
        assert(owners_.empty());
        const auto added = sessions.size();
        const auto now = std::chrono::steady_clock::now();
        slots_.reserve(slots_.size() + added);
        for (auto& s : sessions) {
            s->set_reachability(&reachability_);
            slots_.push_back(slot_t{std::move(s), false, false, std::nullopt, nullptr, now});
        }
        min_size_ += min_contribution ? std::min(*min_contribution, added) : added;
    }

    void backend_pool_t::add_owner(backend_actor_t* owner) {
        std::lock_guard guard(mutex_);
        owners_.insert(owner);
    }

    void backend_pool_t::drop_owner(backend_actor_t* owner) {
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
        serve_waiters_locked();
    }

    std::size_t backend_pool_t::size() const noexcept {
        std::lock_guard guard(mutex_);
        return slots_.size();
    }

    std::size_t backend_pool_t::min_size() const noexcept {
        std::lock_guard guard(mutex_);
        return min_size_;
    }

    std::size_t backend_pool_t::open_count() const noexcept {
        std::lock_guard guard(mutex_);
        return open_count_locked();
    }

    bool backend_pool_t::empty() const noexcept {
        std::lock_guard guard(mutex_);
        return slots_.empty();
    }

    void backend_pool_t::set_fetch_policy(fetch_mode_t mode, std::size_t window_size) noexcept {
        assert(window_size >= 1);
        fetch_mode_.store(mode, std::memory_order_relaxed);
        window_size_.store(window_size < 1 ? 1 : window_size, std::memory_order_relaxed);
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
        std::vector<std::pair<std::size_t, backend_session_t*>> to_close;
        {
            std::lock_guard guard(mutex_);
            if (idle_timeout_.count() <= 0) {
                return 0;
            }
            std::size_t open = 0;
            std::size_t connecting = 0;
            for (const auto& slot : slots_) {
                if (slot.session) {
                    if (slot.session->is_open()) {
                        ++open;
                    }
                    if (slot.session->is_connecting()) {
                        ++connecting;
                    }
                }
            }
            if (open <= min_size_) {
                return 0;
            }
            for (std::size_t i = 0; i < slots_.size() && open > min_size_; ++i) {
                auto& slot = slots_[i];
                if (slot.busy || slot.closing || slot.pin || !slot.session || !slot.session->is_open()) {
                    continue;
                }
                if (connecting > 0 && open <= 1) {
                    break;
                }
                if ((now - slot.idle_since) >= idle_timeout_) {
                    slot.busy = true;
                    slot.closing = true;
                    to_close.emplace_back(i, slot.session.get());
                    --open;
                }
            }
        }
        if (to_close.empty()) {
            return 0;
        }
        for (const auto& [idx, session] : to_close) {
            std::ignore = idx;
            session->close_idle();
        }
        {
            std::lock_guard guard(mutex_);
            const auto done_at = std::chrono::steady_clock::now();
            for (const auto& [idx, session] : to_close) {
                std::ignore = session;
                slots_[idx].closing = false;
                slots_[idx].busy = false;
                slots_[idx].idle_since = done_at;
            }
            serve_waiters_locked();
        }
        return to_close.size();
    }

    backend_pool_t::unique_future backend_pool_t::acquire(const lease_request_t& request) {
        OTX_ZONE_N("backend_pool::acquire");
        actor_zeta::promise<core::result_wrapper_t<slot_id_t>> promise(resource_);
        auto future = promise.get_future();
        std::lock_guard guard(mutex_);
        if (slots_.empty()) {
            promise.set_value(make_error(core::error_code_t::io_error,
                                         "connection \"" + std::string{request.alias} + "\" has no connection open"));
            return future;
        }
        if (request.transaction) {
            const pin_t pin{request.owner, *request.transaction};
            if (auto slot = pin_locked(pin)) {
                auto& target = slots_[slot_index(*slot)];
                if (!target.busy) {
                    target.busy = true;
                    target.holder = request.owner;
                    promise.set_value(*slot);
                } else {
                    waiters_.push_back(waiter_t{request.owner,
                                                request.session,
                                                request.transaction,
                                                false,
                                                request.ending,
                                                request.statement,
                                                std::move(promise),
                                                std::chrono::steady_clock::time_point::max(),
                                                request.timeout,
                                                std::string{request.alias}});
                }
                return future;
            }
            if (request.ending) {
                promise.set_value(make_error(core::error_code_t::internal_error, "the transaction holds no connection"));
                return future;
            }
            if (auto slot = free_locked()) {
                auto& target = slots_[slot_index(*slot)];
                target.busy = true;
                target.pin = pin;
                target.holder = request.owner;
                pins_[pin] = *slot;
                promise.set_value(*slot);
                return future;
            }
            waiters_.push_back(waiter_t{request.owner,
                                        request.session,
                                        request.transaction,
                                        true,
                                        request.ending,
                                        request.statement,
                                        std::move(promise),
                                        std::chrono::steady_clock::now() + request.timeout,
                                        request.timeout,
                                        std::string{request.alias}});
            return future;
        }
        if (auto slot = free_locked()) {
            auto& target = slots_[slot_index(*slot)];
            target.busy = true;
            target.holder = request.owner;
            promise.set_value(*slot);
            return future;
        }
        waiters_.push_back(waiter_t{request.owner,
                                    request.session,
                                    std::nullopt,
                                    false,
                                    false,
                                    request.statement,
                                    std::move(promise),
                                    std::chrono::steady_clock::now() + request.timeout,
                                    request.timeout,
                                    std::string{request.alias}});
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

    core::error_t backend_pool_t::alias_error(std::string_view alias, core::error_t error) const {
        const std::string what = std::string{backend_type_name(key_.dialect)} + " connection '" +
                                 std::string{alias} + "': " + std::string{error.what.c_str()};
        return core::error_t{error.type, std::pmr::string{what, resource_}};
    }

    actor_zeta::unique_future<rows_answer_t>
    backend_pool_t::read_on_slot(slot_id_t slot,
                                 backend_actor_t* owner,
                                 std::string sql,
                                 std::vector<std::optional<std::string>> declared,
                                 std::vector<components::types::complex_logical_type> target_types,
                                 core::date::time_zone_t timezone,
                                 bool as_answered,
                                 std::uint64_t metadata) {
        return session(slot)->send_read(scheduler_,
                                        std::move(sql),
                                        std::move(declared),
                                        std::move(target_types),
                                        timezone,
                                        as_answered,
                                        metadata,
                                        owner);
    }

    actor_zeta::unique_future<void>
    backend_pool_t::stream_read_on_slot(slot_id_t slot,
                                        backend_actor_t* owner,
                                        std::string sql,
                                        std::vector<std::optional<std::string>> declared,
                                        std::vector<components::types::complex_logical_type> target_types,
                                        core::date::time_zone_t timezone,
                                        bool as_answered,
                                        std::uint64_t metadata,
                                        stream_window_t* window) {
        return session(slot)->send_stream_read(scheduler_,
                                               std::move(sql),
                                               std::move(declared),
                                               std::move(target_types),
                                               timezone,
                                               as_answered,
                                               metadata,
                                               window,
                                               owner);
    }

    actor_zeta::unique_future<core::result_wrapper_t<write_answer_t>>
    backend_pool_t::write_on_slot(slot_id_t slot,
                                  backend_actor_t* owner,
                                  std::string sql,
                                  write_kind_t kind,
                                  bool strict_store,
                                  qualified_name_t table) {
        return session(slot)->send_write(scheduler_,
                                         std::move(sql),
                                         kind,
                                         strict_store,
                                         std::move(table),
                                         owner);
    }

    actor_zeta::unique_future<core::error_t>
    backend_pool_t::step_on_slot(slot_id_t slot, backend_actor_t* owner, transaction_step_t step, std::string savepoint) {
        return session(slot)->send_step(scheduler_, step, std::move(savepoint), owner);
    }

    actor_zeta::unique_future<core::result_wrapper_t<federation::discovered_tables_t>>
    backend_pool_t::discover_on_slot(slot_id_t slot, backend_actor_t* owner, qualified_name_t scope) {
        return session(slot)->send_discover(scheduler_, std::move(scope), owner);
    }

    bool backend_pool_t::pinned(const backend_actor_t* owner, std::uint64_t transaction) const {
        std::lock_guard guard(mutex_);
        return pins_.contains(pin_t{owner, transaction});
    }

    std::size_t backend_pool_t::pinned_by(const backend_actor_t* owner) const {
        std::lock_guard guard(mutex_);
        return static_cast<std::size_t>(std::count_if(pins_.begin(), pins_.end(), [owner](const auto& entry) {
            return entry.first.owner == owner;
        }));
    }

    std::size_t backend_pool_t::waiting_by(const backend_actor_t* owner) const {
        std::lock_guard guard(mutex_);
        return static_cast<std::size_t>(
            std::count_if(waiters_.begin(), waiters_.end(), [owner](const waiter_t& w) { return w.owner == owner; }));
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
            const bool own_pin = it->transaction && pins_.contains(pin_t{it->owner, *it->transaction});
            if (it->deadline > now || own_pin) {
                ++it;
                continue;
            }
            const std::string what = "no free connection of \"" + it->alias + "\" within " +
                                     std::to_string(it->timeout.count()) + " ms (pool_size " +
                                     std::to_string(capacity) + ")";
            it->promise.set_value(make_error(core::error_code_t::io_error, what));
            if (it->owner != nullptr) {
                it->owner->wake();
            }
            it = waiters_.erase(it);
        }
    }

    void backend_pool_t::cancel_waiters(backend_actor_t* owner, const components::session::session_id_t& session) {
        OTX_ZONE_N("backend_pool::cancel_waiters");
        std::lock_guard guard(mutex_);
        for (auto it = waiters_.begin(); it != waiters_.end();) {
            if (it->owner != owner || it->session != session || it->ending) {
                ++it;
                continue;
            }
            it->promise.set_value(make_error(core::error_code_t::connection_closed, "the connection is closed"));
            if (it->owner != nullptr) {
                it->owner->wake();
            }
            it = waiters_.erase(it);
        }
    }

    void backend_pool_t::cancel_statement(backend_actor_t* owner,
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

    void backend_pool_t::register_stream_window(stream_window_t* w) {
        if (w == nullptr) {
            return;
        }
        std::lock_guard guard(mutex_);
        active_windows_.insert(w);
    }

    void backend_pool_t::unregister_stream_window(stream_window_t* w) noexcept {
        if (w == nullptr) {
            return;
        }
        std::lock_guard guard(mutex_);
        active_windows_.erase(w);
    }

    void backend_pool_t::cancel_all() noexcept {
        OTX_ZONE_N("backend_pool::cancel_all");
        std::lock_guard guard(mutex_);
        // Cancel active windows under mutex_ so producers blocked in push() wake before sessions cancel.
        for (auto* window : active_windows_) {
            window->cancel();
        }
        for (auto& slot : slots_) {
            slot.session->cancel();
        }
    }

    core::error_t backend_pool_t::make_error(core::error_code_t code, std::string_view what) const {
        return core::error_t(code, std::pmr::string{what.data(), what.size(), resource_});
    }

    std::size_t backend_pool_t::open_count_locked() const noexcept {
        return static_cast<std::size_t>(std::count_if(slots_.begin(), slots_.end(), [](const slot_t& slot) {
            return slot.session && slot.session->is_open();
        }));
    }

    std::optional<slot_id_t> backend_pool_t::free_locked() const noexcept {
        std::optional<slot_id_t> lazy_fallback;
        for (std::size_t i = 0; i < slots_.size(); ++i) {
            if (!slots_[i].busy && !slots_[i].closing && !slots_[i].pin) {
                if (slots_[i].session && slots_[i].session->is_open()) {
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
                    it->promise.set_value(
                        make_error(core::error_code_t::connection_closed,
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
} // namespace otterstax::backends