// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "uuid_to_text.hpp"

#include "otterbrix/translators/arrow_memory_pool.hpp"
#include "otterbrix/translators/error.hpp"
#include "types/uuid_text.hpp"
#include "utility/tracy_profiler.hpp"

// Clash between otterbrix parser macros and Arrow headers
#undef DAY
#undef SECOND

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/extension/uuid.h>
#include <arrow/type.h>

#include <cstring>
#include <utility>
#include <vector>

namespace tsl {
    namespace {
        using array_data_ptr = std::shared_ptr<arrow::ArrayData>;

        bool is_uuid(const arrow::DataType& type) {
            return type.id() == arrow::Type::EXTENSION &&
                   static_cast<const arrow::ExtensionType&>(type).extension_name() == "arrow.uuid";
        }

        arrow::Result<array_data_ptr> uuid_text_array(const array_data_ptr& data, arrow::MemoryPool* pool) {
            const arrow::extension::UuidArray uuids(data);
            const auto& bytes = static_cast<const arrow::FixedSizeBinaryArray&>(*uuids.storage());
            arrow::StringBuilder out{pool};
            ARROW_RETURN_NOT_OK(out.Reserve(bytes.length()));
            for (int64_t row = 0; row < bytes.length(); ++row) {
                if (bytes.IsNull(row)) {
                    ARROW_RETURN_NOT_OK(out.AppendNull());
                    continue;
                }
                std::uint64_t high = 0;
                std::uint64_t low = 0;
                std::memcpy(&high, bytes.GetValue(row), sizeof(high));
                std::memcpy(&low, bytes.GetValue(row) + sizeof(high), sizeof(low));
                ARROW_RETURN_NOT_OK(out.Append(
                    otterstax::uuid_text(absl::MakeUint128(__builtin_bswap64(high), __builtin_bswap64(low)))));
            }
            ARROW_ASSIGN_OR_RAISE(auto text, out.Finish());
            return text->data();
        }

        // `type` over the converted children.
        std::shared_ptr<arrow::DataType> with_children(const std::shared_ptr<arrow::DataType>& type,
                                                       const std::vector<array_data_ptr>& children) {
            switch (type->id()) {
                case arrow::Type::LIST:
                    return arrow::list(type->field(0)->WithType(children[0]->type));
                case arrow::Type::LARGE_LIST:
                    return arrow::large_list(type->field(0)->WithType(children[0]->type));
                case arrow::Type::FIXED_SIZE_LIST:
                    return arrow::fixed_size_list(type->field(0)->WithType(children[0]->type),
                                                  static_cast<const arrow::FixedSizeListType&>(*type).list_size());
                case arrow::Type::STRUCT: {
                    arrow::FieldVector fields;
                    fields.reserve(children.size());
                    for (std::size_t i = 0; i < children.size(); ++i) {
                        fields.push_back(type->field(static_cast<int>(i))->WithType(children[i]->type));
                    }
                    return arrow::struct_(std::move(fields));
                }
                default:
                    return nullptr;
            }
        }

        // Recursive over nested types; the zone sits on the public entry point.
        arrow::Result<array_data_ptr> convert(const array_data_ptr& data, arrow::MemoryPool* pool) {
            if (is_uuid(*data->type)) {
                return uuid_text_array(data, pool);
            }
            std::vector<array_data_ptr> children;
            children.reserve(data->child_data.size());
            bool changed = false;
            for (const auto& child : data->child_data) {
                ARROW_ASSIGN_OR_RAISE(auto converted, convert(child, pool));
                changed = changed || converted != child;
                children.push_back(std::move(converted));
            }
            if (!changed) {
                return data;
            }
            auto type = with_children(data->type, children);
            if (!type) {
                return arrow::Status::NotImplemented("a UUID nested in ", data->type->ToString());
            }
            auto out = data->Copy();
            out->type = std::move(type);
            out->child_data = std::move(children);
            return out;
        }
    } // namespace

    core::result_wrapper_t<std::shared_ptr<arrow::RecordBatch>>
    uuid_to_text(std::pmr::memory_resource* res, const std::shared_ptr<arrow::RecordBatch>& batch) {
        OTX_ZONE_N("tsl::uuid_to_text");
        std::shared_ptr<arrow::RecordBatch> out = batch;
        for (int c = 0; c < batch->num_columns(); ++c) {
            const auto& data = batch->column_data(c);
            auto converted = convert(data, arrow_pool(res));
            if (!converted.ok()) {
                return arrow_error(res, core::error_code_t::internal_error, "uuid_to_text", converted.status());
            }
            if (*converted == data) {
                continue;
            }
            auto replaced = out->SetColumn(c,
                                           batch->schema()->field(c)->WithType((*converted)->type),
                                           arrow::MakeArray(*converted));
            if (!replaced.ok()) {
                return arrow_error(res, core::error_code_t::internal_error, "uuid_to_text", replaced.status());
            }
            out = std::move(*replaced);
        }
        return out;
    }

} // namespace tsl
