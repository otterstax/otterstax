// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/explain_support.hpp"

#include "backends/common/cast_fallback.hpp"
#include "backends/common/remote_names.hpp"
#include "backends/common/scan_sql.hpp"
#include "otterbrix/query_generation/sql_query_generator.hpp"
#include "utility/tracy_profiler.hpp"

#include <algorithm>
#include <span>
#include <sstream>
#include <utility>

namespace otterstax::backends {
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;

    core::result_wrapper_t<std::vector<std::string>>
    format_explain_plan(std::pmr::memory_resource* resource,
                        const components::casts::cast_registry_t& casts,
                        std::string_view request,
                        std::vector<data_chunk_t>& chunks) {
        OTX_ZONE_N("backends::format_explain_plan");
        std::vector<std::string> lines;
        lines.emplace_back("Remote plan:");
        for (auto& chunk : chunks) {
            std::vector<std::string> names;
            names.reserve(chunk.column_count());
            for (std::uint64_t c = 0; c < chunk.column_count(); ++c) {
                const auto& type = chunk.data[c].type();
                names.push_back(type.has_alias() ? type.alias() : std::string{});
                if (type.type() != logical_type::TEXT) {
                    complex_logical_type text_type{logical_type::TEXT, names.back()};
                    auto cast = cast_column_fallback(resource,
                                                     casts,
                                                     request,
                                                     c,
                                                     text_type,
                                                     {},
                                                     chunk.data[c],
                                                     chunk.size());
                    if (cast.has_error()) {
                        return cast.error();
                    }
                    chunk.data[c] = std::move(cast.value());
                }
            }
            for (std::uint64_t r = 0; r < chunk.size(); ++r) {
                std::string line;
                for (std::uint64_t c = 0; c < chunk.column_count(); ++c) {
                    if (chunk.data[c].is_null(r)) {
                        continue;
                    }
                    const std::string cell{chunk.data[c].get_value<std::string_view>(r)};
                    if (chunk.column_count() == 1) {
                        line = cell;
                    } else if (!cell.empty()) {
                        line += (line.empty() ? "" : " ") + names[c] + "=" + cell;
                    }
                }
                std::istringstream text{line};
                for (std::string part; std::getline(text, part);) {
                    lines.push_back("  " + part);
                }
            }
        }
        return lines;
    }

    core::result_wrapper_t<otterstax::explain::scan_t>
    build_explain_insert(std::pmr::memory_resource* resource,
                         const alias_t& alias,
                         std::uint64_t max_rows,
                         const registered_table_t& table,
                         std::string relation,
                         const otterstax::explain::insert_t& insert) {
        const auto& all = table.columns;
        std::vector<const registered_column_t*> written;
        if (insert.columns.empty()) {
            const auto width = std::min(all.size(), insert.width.value_or(all.size()));
            written.reserve(width);
            for (std::size_t i = 0; i < width; ++i) {
                written.push_back(&all[i]);
            }
        }
        for (const auto& name : insert.columns) {
            const auto column = std::find_if(all.begin(), all.end(), [&](const auto& c) { return c.name == name; });
            if (column == all.end()) {
                return core::error_t{
                    core::error_code_t::undefined_column,
                    std::pmr::string{("table \"" + relation + "\" has no column \"" + name + "\"").c_str(), resource}};
            }
            written.push_back(&*column);
        }
        std::vector<const registered_column_t*> sent;
        for (const auto& column : all) {
            const auto at = std::find(written.begin(), written.end(), &column);
            if (at != written.end() &&
                std::find(insert.default_columns.begin(),
                          insert.default_columns.end(),
                          static_cast<std::size_t>(at - written.begin())) == insert.default_columns.end()) {
                sent.push_back(&column);
            }
        }
        std::pmr::vector<complex_logical_type> types(resource);
        std::vector<sql_gen::insert_column_t> columns;
        types.reserve(sent.size());
        columns.reserve(sent.size());
        for (const auto* column : sent) {
            columns.push_back({column->remote, types.size(), {}});
            types.push_back(named_column_type(*column));
        }
        data_chunk_t row(resource, types, 1);
        for (std::size_t i = 0; i < types.size(); ++i) {
            if (types[i].type() == logical_type::TIMESTAMP || types[i].type() == logical_type::TIMESTAMP_TZ) {
                // ClickHouse INSERT of a timestamp emits a setting prefix before VALUES.
                row.data[i].data<std::int64_t>()[0] = 0;
            } else {
                row.data[i].set_null(0, true);
            }
        }
        row.set_cardinality(1);
        const auto remote = remote_columns_of(table);
        auto sql = sql_gen::generate_insert_rows(alias.kind,
                                                 generator_target(alias.kind, table),
                                                 columns,
                                                 row,
                                                 resource,
                                                 insert.returning ? std::span<const std::string>{remote}
                                                                  : std::span<const std::string>{});
        if (sql.has_error()) {
            return sql.error();
        }
        const std::string values = "VALUES (";
        const std::string returning = insert.returning ? ") RETURNING " : ");";
        auto& text = sql.value();
        const auto values_pos = text.find(values);
        const auto returning_pos = text.rfind(returning);
        if (values_pos == std::string::npos || returning_pos == std::string::npos ||
            returning_pos < values_pos + values.size()) {
            return core::error_t{core::error_code_t::internal_error,
                                 std::pmr::string{"unexpected INSERT SQL shape in EXPLAIN", resource}};
        }
        const auto from = values_pos + values.size();
        text.replace(from, returning_pos - from + 1, "...), ...");

        std::vector<complex_logical_type> answered;
        answered.reserve(all.size());
        for (const auto& column : all) {
            answered.push_back(named_column_type(column));
        }
        otterstax::explain::scan_t out;
        out.relation = std::move(relation);
        out.connection = alias.name + " (" + std::string{dialect_kind_name(alias.kind)} + ")";
        out.lines = {"Remote SQL: " + text,
                     "Values: " + otterstax::explain::columns_text({types.data(), types.size()}) + "; at most " +
                         std::to_string(std::min<std::uint64_t>(max_rows, components::vector::DEFAULT_VECTOR_CAPACITY)) +
                         " rows in a statement",
                     "Expected: " + (insert.returning ? otterstax::explain::columns_text(answered)
                                                      : std::string{"the number of rows inserted"}),
                     "Remote plan: not asked for, the backend only stores the rows"};
        return out;
    }
} // namespace otterstax::backends
