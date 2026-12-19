// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "session/explain_scans.hpp"

#include "utility/tracy_profiler.hpp"

#include <algorithm>
#include <charconv>
#include <string>
#include <string_view>

namespace otterstax::session {

    namespace {
        // A marked line: what stands before the mark, the access, the relation, the indent of its details.
        struct marked_line_t {
            std::string_view label;
            otterstax::explain::access_t access;
            std::string_view relation;
            std::size_t indent{0};
        };
        std::optional<marked_line_t> marked(std::string_view line) {
            const auto first = line.find(otterstax::explain::table_mark);
            if (first == std::string_view::npos) {
                return std::nullopt;
            }
            const auto second = line.find(otterstax::explain::table_mark, first + 1);
            marked_line_t out{line.substr(0, first),
                              static_cast<otterstax::explain::access_t>(line[first + 1]),
                              line.substr(first + 2, second - first - 2),
                              0};
            std::from_chars(line.data() + second + 1, line.data() + line.size(), out.indent);
            return out;
        }
    } // namespace

    std::optional<std::string> inserted_table(const std::vector<std::string>& lines) {
        for (const auto& line : lines) {
            if (const auto at = marked(line); at && at->access == otterstax::explain::access_t::remote_insert) {
                return std::string{at->relation};
            }
        }
        return std::nullopt;
    }

    core::result_wrapper_t<std::vector<std::string>>
    place_tables(std::pmr::memory_resource* resource,
                 std::vector<std::string> lines,
                 std::vector<otterstax::explain::scan_t> accesses,
                 const std::function<bool(std::string_view)>& is_kafka_source) {
        OTX_ZONE_N("session::place_tables");
        namespace explain = otterstax::explain;
        std::vector<std::string> out;
        for (auto& line : lines) {
            const auto at = marked(line);
            if (!at) {
                out.push_back(std::move(line));
                continue;
            }
            const std::string label{at->label};
            if (at->access == explain::access_t::local_read) {
                // otterbrix names a local table by its last part only.
                if (is_kafka_source(at->relation) && label.ends_with(at->relation)) {
                    out.push_back(label.substr(0, label.size() - at->relation.size()) + "kafka." +
                                  std::string{at->relation} + std::string{explain::received_from_kafka});
                } else {
                    out.push_back(label + std::string{explain::by_engine});
                }
                continue;
            }
            const auto told = std::find_if(accesses.begin(), accesses.end(), [&](const auto& one) {
                return one.relation == at->relation;
            });
            if (told == accesses.end() || told->lines.empty()) {
                const std::string what = "EXPLAIN: what is sent to the backend for \"" + std::string{at->relation} +
                                         "\" is not known";
                return core::error_t{core::error_code_t::internal_error, std::pmr::string{what.c_str(), resource}};
            }
            out.push_back(label + (at->access == explain::access_t::remote_insert
                                       ? explain::written_to(told->connection)
                                       : explain::read_from(told->connection)));
            for (const auto& detail : told->lines) {
                out.push_back(std::string(at->indent, ' ') + detail);
            }
            accesses.erase(told);
        }
        return out;
    }

} // namespace otterstax::session
