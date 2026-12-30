// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <components/types/types.hpp>
#include <components/types/uuid.hpp>

#include <string>

namespace otterstax {
    // The canonical text of a UUID: 36 characters, lower case.
    inline std::string uuid_text(components::types::uint128_t value) {
        std::string text(components::types::UUID_TEXT_SIZE, '\0');
        components::types::write_uuid(value, text.data());
        return text;
    }
} // namespace otterstax
