// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "explain_renderer.hpp"

#include "types/explain_text.hpp"
#include "utility/tracy_profiler.hpp"

#include <components/types/types.hpp>
#include <components/vector/data_chunk.hpp>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

namespace otterstax::runtime {

    namespace {
        using node_t = services::collection::explain_plan_node;

        // otterbrix names a connection's table connection.database.schema.table; a client names it
        // without the database.
        std::string client_name(std::string_view relation) {
            if (std::count(relation.begin(), relation.end(), '.') != 3) {
                return std::string{relation};
            }
            const auto connection = relation.find('.');
            const auto database = relation.find('.', connection + 1);
            return std::string{relation.substr(0, connection)} + std::string{relation.substr(database)};
        }

        // What the session completes (session::place_tables).
        std::string marked(explain::access_t access, std::string_view relation, std::size_t indent) {
            return explain::table_mark + std::string{static_cast<char>(access)} + std::string{relation} +
                   explain::table_mark + std::to_string(indent);
        }

        struct renderer_t {
            std::vector<std::string> lines;
            int sub_queries{0};

            // Laid out as PostgreSQL's: the details and the children two columns right of the label, a
            // child behind its arrow. `prefix`: what stands before the label.
            void node(const node_t& at, std::string prefix) {
                std::string line = std::move(prefix);
                const auto indent = line.size() + 2;
                // A write otterbrix sends itself names its table in the label.
                const std::string_view label{at.label};
                const auto written = label.starts_with("Foreign ") ? label.find(" on ") : std::string_view::npos;
                if (written != std::string_view::npos) {
                    line += std::string{label.substr(0, written + 4)} + client_name(label.substr(written + 4));
                } else {
                    line += label;
                }
                if (!at.relation.empty()) {
                    line += " on " + client_name(at.relation);
                }
                auto detail = at.details.begin();
                if (detail != at.details.end() && detail->starts_with(explain::pushed_prefix)) {
                    line += explain::pushed_to(std::string_view{*detail}.substr(explain::pushed_prefix.size()));
                    ++detail;
                } else if (at.label == "Foreign Scan" && !at.relation.empty()) {
                    line += marked(explain::access_t::remote_read, at.relation, indent);
                } else if (written != std::string_view::npos) {
                    line += marked(explain::access_t::remote_insert, label.substr(written + 4), indent);
                } else if (label.ends_with("Scan") && !at.relation.empty()) {
                    line += marked(explain::access_t::local_read, at.relation, indent);
                } else {
                    line += explain::by_engine;
                }
                lines.push_back(std::move(line));
                for (; detail != at.details.end(); ++detail) {
                    lines.push_back(std::string(indent, ' ') + std::string{*detail});
                }
                for (const auto& child : at.children) {
                    node(child, std::string(indent, ' ') + "->  ");
                }
                for (const auto& sub_query : at.subplans) {
                    lines.push_back(std::string(indent, ' ') + "InitPlan " + std::to_string(++sub_queries) +
                                    " (returns $" + std::to_string(sub_query.subplan_returns) + "): " +
                                    std::string{explain::sub_query_note});
                    node(sub_query, std::string(indent + 2, ' ') + "->  ");
                }
            }
        };
    } // namespace

    components::cursor::cursor_t_ptr
    render_explain(std::pmr::memory_resource* resource, const node_t& root, bool /*analyze*/) {
        OTX_ZONE_N("runtime::render_explain");
        renderer_t out;
        out.node(root, {});
        return components::cursor::make_cursor(resource, explain::chunks_of(resource, out.lines));
    }

} // namespace otterstax::runtime
