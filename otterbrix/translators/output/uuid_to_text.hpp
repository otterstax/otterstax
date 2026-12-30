// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <core/result_wrapper.hpp>

// Clash between otterbrix parser and arrow
#undef DAY
#undef SECOND

#include <arrow/record_batch.h>

#include <memory>
#include <memory_resource>

namespace tsl {

    // `batch` with every arrow.uuid column, and every one nested in a list or a struct, as utf8 holding
    // the UUIDs' text: for a consumer without a UUID type (a CSV file, a Spark client). The other
    // columns are shared, and a batch without a UUID is answered as it is.
    [[nodiscard]] core::result_wrapper_t<std::shared_ptr<arrow::RecordBatch>>
    uuid_to_text(std::pmr::memory_resource* res, const std::shared_ptr<arrow::RecordBatch>& batch);

} // namespace tsl
