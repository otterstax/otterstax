// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

namespace otterstax::federation {
    // Negative cache after a failed connect (default 10 s), owned by backend_pool_t and shared
    // across its agents so a down backend fails fast without every agent re-probing.
    class reachability_t {
    public:
        [[nodiscard]] bool is_unreachable() const noexcept {
            return now_ms() < unreachable_until_.load(std::memory_order_relaxed);
        }

        void mark_unreachable() noexcept {
            unreachable_until_.store(now_ms() + interval_ms_.load(std::memory_order_relaxed),
                                     std::memory_order_relaxed);
        }

        void mark_reachable() noexcept { unreachable_until_.store(0, std::memory_order_relaxed); }

        [[nodiscard]] std::chrono::milliseconds interval() const noexcept {
            return std::chrono::milliseconds{interval_ms_.load(std::memory_order_relaxed)};
        }

        void set_interval(std::chrono::milliseconds interval) noexcept {
            interval_ms_.store(interval.count(), std::memory_order_relaxed);
        }

    private:
        static std::int64_t now_ms() noexcept {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now().time_since_epoch())
                .count();
        }

        static constexpr auto default_interval = std::chrono::seconds{10};

        std::atomic<std::int64_t> unreachable_until_{0}; // steady-clock epoch ms; 0: reachable
        std::atomic<std::int64_t> interval_ms_{std::chrono::milliseconds{default_interval}.count()};
    };
} // namespace otterstax::federation
