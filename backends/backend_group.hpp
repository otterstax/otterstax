// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "otterbrix/federation/backend_pool.hpp"
#include "otterbrix/federation/connection_actor.hpp"

#include <memory>
#include <memory_resource>
#include <string>
#include <utility>
#include <vector>

namespace otterstax::backends {
    // One physical backend (backend_key_t) and every connection actor targeting it.
    // Declaration order is the lifetime contract: pool_ outlives actors_ (each holds backend_pool_t&).
    class backend_group_t final {
    public:
        backend_group_t(std::pmr::memory_resource* resource,
                        federation::backend_key_t key,
                        federation::backend_pool_t::scheduler_t* scheduler)
            : pool_(resource, std::move(key), scheduler) {}
        backend_group_t(const backend_group_t&) = delete;
        backend_group_t& operator=(const backend_group_t&) = delete;

        federation::backend_pool_t pool_;
        std::vector<federation::connection_actor_ptr> actors_;
        std::vector<std::string> aliases_;
    };

    using backend_group_ptr = std::unique_ptr<backend_group_t>;
} // namespace otterstax::backends
