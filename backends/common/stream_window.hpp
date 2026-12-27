// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "backends/common/backend_actor.hpp"

#include <components/vector/data_chunk.hpp>
#include <core/result_wrapper.hpp>

#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <utility>

namespace otterstax::backends {
    enum class fetch_mode_t : std::uint8_t
    {
        buffer,
        stream
    };

    enum class push_status_t : std::uint8_t
    {
        ok,
        cancelled,
        timed_out
    };

    enum class try_push_status_t : std::uint8_t
    {
        ok,
        full,
        cancelled
    };

    enum class pop_status_t : std::uint8_t
    {
        page,
        empty_wait,
        eof,
        error
    };

    // Single-owner bounded FIFO window between one session I/O producer and its owning actor.
    // The actor must keep the window alive until mark_producer_done() has run.
    class stream_window_t final {
    public:
        stream_window_t(std::size_t capacity, backend_actor_t* owner)
            : capacity_(capacity)
            , owner_(owner) {
            assert(capacity_ >= 1);
        }

        stream_window_t(const stream_window_t&) = delete;
        stream_window_t& operator=(const stream_window_t&) = delete;
        stream_window_t(stream_window_t&&) = delete;
        stream_window_t& operator=(stream_window_t&&) = delete;

        [[nodiscard]] push_status_t push(components::vector::data_chunk_t page,
                                         std::chrono::steady_clock::time_point deadline) {
            std::unique_lock lock(mutex_);
            if (!space_cv_.wait_until(lock, deadline, [this] { return cancelled_ || pages_.size() < capacity_; })) {
                return cancelled_ ? push_status_t::cancelled : push_status_t::timed_out;
            }
            if (cancelled_) {
                return push_status_t::cancelled;
            }
            pages_.push_back(std::move(page));
            lock.unlock();
            if (owner_ != nullptr) {
                owner_->wake();
            }
            return push_status_t::ok;
        }

        // Non-blocking push for event-loop producers that cannot wait on backpressure.
        [[nodiscard]] try_push_status_t try_push(components::vector::data_chunk_t&& page) {
            std::unique_lock lock(mutex_);
            if (cancelled_) {
                return try_push_status_t::cancelled;
            }
            if (pages_.size() >= capacity_) {
                return try_push_status_t::full;
            }
            pages_.push_back(std::move(page));
            lock.unlock();
            if (owner_ != nullptr) {
                owner_->wake();
            }
            return try_push_status_t::ok;
        }

        void finish_eof() noexcept {
            {
                std::lock_guard lock(mutex_);
                eof_ = true;
            }
            if (owner_ != nullptr) {
                owner_->wake();
            }
        }

        void finish_error(core::error_t err) {
            {
                std::lock_guard lock(mutex_);
                if (!error_.contains_error()) {
                    error_ = std::move(err);
                }
                eof_ = true;
            }
            if (owner_ != nullptr) {
                owner_->wake();
            }
        }

        // Snapshot owner_ before releasing mutex_: the actor may destroy this window right after producer_done_ flips.
        void mark_producer_done() noexcept {
            backend_actor_t* owner = nullptr;
            {
                std::lock_guard lock(mutex_);
                producer_done_ = true;
                eof_ = true;
                owner = owner_;
            }
            if (owner != nullptr) {
                owner->wake();
            }
        }

        [[nodiscard]] pop_status_t try_pop(components::vector::data_chunk_t& out, core::error_t& err_out) {
            std::unique_lock lock(mutex_);
            if (!pages_.empty()) {
                out = std::move(pages_.front());
                pages_.pop_front();
                lock.unlock();
                space_cv_.notify_one();
                return pop_status_t::page;
            }
            if (error_.contains_error()) {
                err_out = error_;
                return pop_status_t::error;
            }
            if (eof_ || cancelled_) {
                return pop_status_t::eof;
            }
            return pop_status_t::empty_wait;
        }

        void cancel() noexcept {
            {
                std::lock_guard lock(mutex_);
                cancelled_ = true;
                pages_.clear();
            }
            space_cv_.notify_all();
        }

        [[nodiscard]] bool is_cancelled() const noexcept {
            std::lock_guard lock(mutex_);
            return cancelled_;
        }

        [[nodiscard]] bool is_producer_done() const noexcept {
            std::lock_guard lock(mutex_);
            return producer_done_;
        }

        [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

    private:
        const std::size_t capacity_;
        backend_actor_t* const owner_;
        mutable std::mutex mutex_;
        std::condition_variable space_cv_;
        std::deque<components::vector::data_chunk_t> pages_;
        core::error_t error_{core::error_t::no_error()};
        bool eof_{false};
        bool cancelled_{false};
        bool producer_done_{false};
    };

    // Guarantees mark_producer_done() runs on every exit path of a dialect stream producer.
    class stream_producer_guard_t final {
    public:
        explicit stream_producer_guard_t(stream_window_t* window) noexcept
            : window_(window) {}
        stream_producer_guard_t(const stream_producer_guard_t&) = delete;
        stream_producer_guard_t& operator=(const stream_producer_guard_t&) = delete;
        ~stream_producer_guard_t() {
            if (window_ != nullptr) {
                window_->mark_producer_done();
            }
        }

    private:
        stream_window_t* window_;
    };
} // namespace otterstax::backends