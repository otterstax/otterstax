// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "backends/common/scan_sql.hpp"

#include "otterbrix/query_generation/sql_query_generator.hpp"
#include "utility/tracy_profiler.hpp"

#include <components/expressions/compare_expression.hpp>
#include <components/logical_plan/node_aggregate.hpp>
#include <components/logical_plan/node_delete.hpp>
#include <components/logical_plan/node_update.hpp>

#include <algorithm>
#include <deque>
#include <utility>

namespace otterstax::backends {
    namespace disk = services::disk;
    using namespace components::logical_plan;
    using components::types::complex_logical_type;

    namespace {
        void preorder(const node_t& node, std::vector<const node_t*>& order, std::vector<std::size_t>& sizes) {
            const auto at = order.size();
            order.push_back(&node);
            sizes.push_back(1);
            for (const auto& child : node.children()) {
                if (child) {
                    preorder(*child, order, sizes);
                }
            }
            sizes[at] = order.size() - at;
        }

        bool is_clause(node_type type) noexcept {
            switch (type) {
                case node_type::match_t:
                case node_type::group_t:
                case node_type::having_t:
                case node_type::sort_t:
                case node_type::limit_t:
                case node_type::select_t:
                    return true;
                default:
                    return false;
            }
        }

        bool table_block(const node_t& node) {
            return node.type() == node_type::aggregate_t && node.table_oid() != components::catalog::INVALID_OID &&
                   std::all_of(node.children().begin(), node.children().end(), [](const node_ptr& child) {
                       return child && is_clause(child->type());
                   });
        }

        std::vector<components::expressions::expression_ptr>
        conjuncts_of(const components::expressions::expression_ptr& where) {
            using components::expressions::compare_expression_t;
            using components::expressions::compare_type;
            using components::expressions::expression_group;
            if (where && where->group() == expression_group::compare) {
                const auto& compare = static_cast<const compare_expression_t&>(*where);
                if (compare.type() == compare_type::union_and) {
                    return {compare.children().begin(), compare.children().end()};
                }
            }
            return {where};
        }

        sql_gen::column_map_t column_map_of(const registered_table_t& table) {
            sql_gen::column_map_t map;
            map.reserve(table.columns.size());
            for (const auto& column : table.columns) {
                map.emplace(column.name, sql_gen::remote_column_t{column.remote, column.type});
            }
            return map;
        }

        core::error_t missing_table_error(std::pmr::memory_resource* resource, oid_t oid) {
            return core::error_t{
                core::error_code_t::undefined_object,
                std::pmr::string{("the backend of OtterStax has no table of oid " +
                                  std::to_string(static_cast<std::uint32_t>(oid)))
                                     .c_str(),
                                 resource}};
        }

        // std::deque keeps element addresses stable across pushes for statement_target_t pointers.
        struct block_speller_t {
            const detached_block_t& block;
            const table_lookup_fn& lookup_table;
            backend_type_t kind;
            std::deque<sql_gen::column_map_t> maps;
            std::deque<std::vector<std::string>> columns;
            std::vector<sql_gen::relation_t> relations;

            std::optional<qualified_name_t> spell(oid_t oid) {
                const auto* detached = block.table(oid);
                auto registered = lookup_table(oid);
                if (detached == nullptr || !registered) {
                    return std::nullopt;
                }
                auto& map = maps.emplace_back();
                auto& cols = columns.emplace_back();
                cols.reserve(detached->columns.size());
                for (const auto& column : detached->columns) {
                    std::string remote{column.name};
                    for (const auto& known : registered->columns) {
                        if (known.attoid == column.attoid) {
                            remote = known.remote;
                        }
                    }
                    map.emplace(std::string{column.name}, sql_gen::remote_column_t{remote, column.type});
                    cols.push_back(std::move(remote));
                }
                return generator_target(kind, *registered);
            }
        };

        std::vector<std::size_t> full_column_positions(std::size_t count) {
            std::vector<std::size_t> positions;
            positions.reserve(count);
            for (std::size_t c = 0; c < count; ++c) {
                positions.push_back(c);
            }
            return positions;
        }

        void append_column_types(const detached_table_t& table,
                                 std::span<const std::size_t> positions,
                                 std::vector<complex_logical_type>& out) {
            for (const auto position : positions) {
                if (position < table.columns.size()) {
                    auto type = table.columns[position].type;
                    type.set_alias(std::string{table.columns[position].name});
                    out.push_back(std::move(type));
                }
            }
        }

        void add_take(offer_state_t& state,
                      std::pmr::vector<disk::block_take_t>& takes,
                      std::uint32_t preorder_idx,
                      take_t take,
                      const std::string& preview,
                      std::pmr::vector<std::uint32_t> residual) {
            const auto request = "take " + std::to_string((*state.next_take_id)++);
            disk::block_take_t answer{preorder_idx,
                                      std::pmr::string{request, state.resource},
                                      std::pmr::vector<std::pmr::string>{state.resource},
                                      std::move(residual)};
            answer.explain.emplace_back(("Remote SQL: " + preview).c_str());
            takes.push_back(std::move(answer));
            state.takes->emplace(request, std::move(take));
        }

        core::error_t refuse_block(offer_state_t& state, std::uint64_t block_id, const std::string& why) {
            state.blocks->erase(block_id);
            return core::error_t{core::error_code_t::unimplemented_yet,
                                 std::pmr::string{why.c_str(), state.resource}};
        }

        core::result_wrapper_t<std::pmr::vector<disk::block_take_t>>
        offer_write_root(const disk::execution_context_t& ctx,
                         std::uint64_t block_id,
                         const node_t& root,
                         const components::vector::storage_parameters& parameters,
                         offer_state_t& state) {
            const auto& target = *state.alias;
            const auto& caps = state.capabilities;
            const bool update = root.type() == node_type::update_t;
            const auto& returning = update ? static_cast<const node_update_t&>(root).returning()
                                           : static_cast<const node_delete_t&>(root).returning();
            const auto* table = state.blocks->at(block_id)->table(root.table_oid());
            const std::string name =
                table ? table->name.to_string() : std::to_string(static_cast<std::uint32_t>(root.table_oid()));
            const std::string verb = update ? "UPDATE" : "DELETE";
            if (!caps.transactions && in_block(ctx.txn)) {
                return refuse_block(state,
                                    block_id,
                                    verb + " of \"" + name + "\": connection \"" + target.name + "\" (" +
                                        std::string{dialect_kind_name(target.kind)} +
                                        ") has no transactions: a write inside a transaction block is not supported");
            }
            if (!returning.empty() && !caps.returning) {
                return refuse_block(state,
                                    block_id,
                                    verb + " ... RETURNING of \"" + name + "\" is not supported: " +
                                        std::string{dialect_kind_name(target.kind)} + " mutations answer no rows");
            }
            take_t take;
            take.block = block_id;
            take.node = state.blocks->at(block_id)->root;
            take.write = true;
            auto preview = take_sql(state.resource,
                                    target.kind,
                                    take,
                                    *state.blocks,
                                    state.lookup_table,
                                    &parameters,
                                    true,
                                    !returning.empty(),
                                    state.clock);
            if (preview.has_error()) {
                return refuse_block(state,
                                    block_id,
                                    verb + " of \"" + name + "\" cannot run as one statement of connection \"" +
                                        target.name + "\": " + std::string{preview.error().what});
            }
            std::pmr::vector<disk::block_take_t> takes{state.resource};
            add_take(state, takes, 0, std::move(take), preview.value(), std::pmr::vector<std::uint32_t>{state.resource});
            return takes;
        }

        core::error_t record_whole_read(std::uint64_t block_id,
                                        const node_t& node,
                                        const components::vector::storage_parameters& parameters,
                                        std::vector<whole_read_t>* whole_reads,
                                        offer_state_t& state) {
            if (whole_reads == nullptr || node.type() != node_type::aggregate_t) {
                return core::error_t::no_error();
            }
            const auto* table = state.blocks->at(block_id)->table(node.table_oid());
            const auto registered = state.lookup_table(node.table_oid());
            if (table == nullptr || !registered) {
                return core::error_t::no_error();
            }
            take_t read;
            read.block = block_id;
            read.table_read = true;
            read.table = node.table_oid();
            const auto& columns = static_cast<const node_aggregate_t&>(node).projected_cols();
            read.columns.assign(columns.begin(), columns.end());
            if (read.columns.empty()) {
                read.columns = full_column_positions(table->columns.size());
            }
            const bool filtered = std::any_of(node.children().begin(), node.children().end(), [](const node_ptr& child) {
                return child && child->type() == node_type::match_t;
            });
            if (!filtered) {
                read.limit = static_cast<const node_aggregate_t&>(node).read_cap().to_disk();
            }
            whole_read_t out{registered->name.to_string(), {}, {}};
            append_column_types(*table, read.columns, out.types);
            auto sql = take_sql(state.resource,
                                state.alias->kind,
                                read,
                                *state.blocks,
                                state.lookup_table,
                                &parameters,
                                false,
                                false,
                                state.clock);
            if (sql.has_error()) {
                return sql.error();
            }
            out.sql = std::move(sql.value());
            whole_reads->push_back(std::move(out));
            return core::error_t::no_error();
        }

        bool try_offer_partial_scan(std::uint64_t block_id,
                                    const node_t& node,
                                    const std::vector<const node_t*>& order,
                                    std::size_t node_pos,
                                    const components::vector::storage_parameters& parameters,
                                    offer_state_t& state,
                                    std::pmr::vector<disk::block_take_t>& takes) {
            const auto* table = state.blocks->at(block_id)->table(node.table_oid());
            const node_t* where = nullptr;
            for (const auto& child : node.children()) {
                if (child->type() == node_type::match_t && !child->expressions().empty()) {
                    where = child.get();
                }
            }
            if (where == nullptr || table == nullptr) {
                return false;
            }
            const auto& aggregate = static_cast<const node_aggregate_t&>(node);
            take_t read;
            read.block = block_id;
            read.node = node_ptr{const_cast<node_t*>(&node)};
            read.table_read = true;
            read.table = node.table_oid();
            read.columns.assign(aggregate.projected_cols().begin(), aggregate.projected_cols().end());
            std::pmr::vector<std::uint32_t> residual{state.resource};
            const auto conjuncts = conjuncts_of(where->expressions().front());
            for (std::size_t c = 0; c < conjuncts.size(); ++c) {
                read.where = {conjuncts[c]};
                if (take_sql(state.resource,
                             state.alias->kind,
                             read,
                             *state.blocks,
                             state.lookup_table,
                             &parameters,
                             true,
                             false,
                             state.clock)
                        .has_error()) {
                    residual.push_back(static_cast<std::uint32_t>(c));
                }
            }
            if (residual.size() >= conjuncts.size()) {
                return false;
            }
            read.where.clear();
            for (std::size_t c = 0; c < conjuncts.size(); ++c) {
                if (std::find(residual.begin(), residual.end(), c) == residual.end()) {
                    read.where.push_back(conjuncts[c]);
                }
            }
            const auto positions =
                read.columns.empty() ? full_column_positions(table->columns.size()) : read.columns;
            append_column_types(*table, positions, read.types);
            auto preview = take_sql(state.resource,
                                    state.alias->kind,
                                    read,
                                    *state.blocks,
                                    state.lookup_table,
                                    &parameters,
                                    true,
                                    false,
                                    state.clock);
            if (preview.has_error()) {
                return false;
            }
            const auto at = std::find(order.begin() + static_cast<std::ptrdiff_t>(node_pos), order.end(), where);
            add_take(state,
                     takes,
                     static_cast<std::uint32_t>(at - order.begin()),
                     std::move(read),
                     preview.value(),
                     std::move(residual));
            return true;
        }
    } // namespace

    std::string container_of(const std::map<oid_t, registered_table_t>& tables,
                             backend_type_t kind,
                             const qualified_name_t& name) {
        const bool by_schema = kind == backend_type_t::PostgreSQL;
        for (const auto& [oid, table] : tables) {
            if (table.name.connection.t == name.connection.t && table.name.database.t == name.database.t &&
                (!by_schema || table.name.schema.t == name.schema.t)) {
                return table.container;
            }
        }
        return by_schema ? name.schema.t : name.database.t;
    }

    qualified_name_t generator_target(backend_type_t kind, const registered_table_t& table) {
        return federation::generator_name(
            kind,
            federation::remote_table_name_t{table.container, table.container, table.remote});
    }

    std::vector<std::string> remote_columns_of(const registered_table_t& table) {
        std::vector<std::string> out;
        out.reserve(table.columns.size());
        for (const auto& column : table.columns) {
            out.push_back(column.remote);
        }
        return out;
    }

    complex_logical_type named_column_type(const registered_column_t& column) {
        auto type = column.type;
        type.set_alias(column.name);
        return type;
    }

    std::optional<std::string> declared_column_type(const registered_column_t& column) {
        if (column.remote_type.empty()) {
            return std::nullopt;
        }
        return column.remote_type;
    }

    bool in_block(const components::table::transaction_data& txn) noexcept { return txn.command_id != 0; }

    bool node_returns_rows(const node_t& node) {
        if (node.type() == node_type::update_t) {
            return !static_cast<const node_update_t&>(node).returning().empty();
        }
        return node.type() == node_type::delete_t && !static_cast<const node_delete_t&>(node).returning().empty();
    }

    core::result_wrapper_t<std::string> generate_scan_sql(std::pmr::memory_resource* resource,
                                                          backend_type_t kind,
                                                          const registered_table_t& table,
                                                          std::span<const std::size_t> positions,
                                                          std::int64_t limit) {
        const auto map = column_map_of(table);
        const auto all = remote_columns_of(table);
        const sql_gen::statement_target_t target{generator_target(kind, table), {}, &map, nullptr, all, {}};
        return sql_gen::generate_table_read(kind, target, positions, {}, nullptr, limit, resource);
    }

    components::graph_execution_context clock_of(const services::disk::execution_context_t& ctx) {
        return {ctx.session_tz, ctx.transaction_time, ctx.statement_time};
    }

    core::result_wrapper_t<std::string> take_sql(std::pmr::memory_resource* resource,
                                                 backend_type_t kind,
                                                 const take_t& take,
                                                 const block_map_t& blocks,
                                                 const table_lookup_fn& lookup_table,
                                                 const components::vector::storage_parameters* parameters,
                                                 bool placeholders,
                                                 bool returning,
                                                 const components::graph_execution_context& clock,
                                                 sql_gen::statement_needs_t* needs) {
        const auto& block = *blocks.at(take.block);
        const sql_gen::generation_options_t options{.placeholders = placeholders,
                                                    .validated = true,
                                                    .returning = returning,
                                                    .clock = &clock};
        block_speller_t speller{block, lookup_table, kind, {}, {}, {}};

        if (take.table_read) {
            auto name = speller.spell(take.table);
            if (!name) {
                return missing_table_error(resource, take.table);
            }
            const sql_gen::statement_target_t target{*name, {}, &speller.maps.back(), nullptr, speller.columns.back(), {}};
            return sql_gen::generate_table_read(kind,
                                                target,
                                                take.columns,
                                                take.where,
                                                parameters,
                                                take.limit,
                                                resource,
                                                options);
        }
        const auto& node = *take.node;
        if (node.type() == node_type::update_t || node.type() == node_type::delete_t) {
            auto name = speller.spell(node.table_oid());
            if (!name) {
                return missing_table_error(resource, node.table_oid());
            }
            const auto* map = &speller.maps.back();
            const std::span<const std::string> all{speller.columns.back()};
            qualified_name_t from;
            const sql_gen::column_map_t* from_map = nullptr;
            for (const auto& child : node.children()) {
                if (child && child->type() == node_type::aggregate_t &&
                    child->table_oid() != components::catalog::INVALID_OID) {
                    auto source = speller.spell(child->table_oid());
                    if (!source) {
                        return missing_table_error(resource, child->table_oid());
                    }
                    from = *source;
                    from_map = &speller.maps.back();
                }
            }
            const sql_gen::statement_target_t target{*name, from, map, from_map, all, {}};
            return sql_gen::generate_query(take.node, parameters, kind, target, resource, options, needs);
        }
        if (table_block(node)) {
            auto name = speller.spell(node.table_oid());
            if (!name) {
                return missing_table_error(resource, node.table_oid());
            }
            const sql_gen::statement_target_t target{*name, {}, &speller.maps.back(), nullptr, speller.columns.back(), {}};
            return sql_gen::generate_query(take.node, parameters, kind, target, resource, options);
        }
        std::vector<const node_t*> order;
        std::vector<std::size_t> sizes;
        preorder(node, order, sizes);
        for (const auto* leaf : order) {
            if (leaf->type() != node_type::aggregate_t || leaf->table_oid() == components::catalog::INVALID_OID) {
                continue;
            }
            auto name = speller.spell(leaf->table_oid());
            if (!name) {
                return missing_table_error(resource, leaf->table_oid());
            }
            speller.relations.push_back(
                sql_gen::relation_t{leaf, *name, &speller.maps.back(), speller.columns.back()});
        }
        const sql_gen::statement_target_t target{{}, {}, nullptr, nullptr, {}, speller.relations};
        return sql_gen::generate_query(take.node, parameters, kind, target, resource, options);
    }

    core::result_wrapper_t<std::pmr::vector<disk::block_take_t>>
    offer_block(const disk::execution_context_t& ctx,
                std::unique_ptr<detached_block_t> block,
                const components::vector::storage_parameters& parameters,
                std::vector<whole_read_t>* whole_reads,
                offer_state_t& state) {
        OTX_ZONE_N("backends::offer_block");
        std::pmr::vector<disk::block_take_t> takes{state.resource};
        if (!block->root || block->tables.empty()) {
            return takes;
        }
        if (federation::fold_identifier(block->tables.front().name.connection.t) != state.folded_name) {
            return takes;
        }
        state.clock = clock_of(ctx);
        const auto block_id = (*state.next_block_id)++;
        state.blocks->emplace(block_id, std::move(block));
        const auto& root = *state.blocks->at(block_id)->root;

        if (root.type() == node_type::update_t || root.type() == node_type::delete_t) {
            return offer_write_root(ctx, block_id, root, parameters, state);
        }

        core::error_t unsaid = core::error_t::no_error();
        std::vector<const node_t*> order;
        std::vector<std::size_t> sizes;
        preorder(root, order, sizes);
        for (std::size_t i = 0; i < order.size();) {
            const auto* node = order[i];
            const bool relation = node->type() == node_type::aggregate_t || node->type() == node_type::join_t;
            if (!relation || !node->has_output_types()) {
                if (auto err = record_whole_read(block_id, *node, parameters, whole_reads, state);
                    err.contains_error()) {
                    unsaid = std::move(err);
                }
                ++i;
                continue;
            }
            take_t whole;
            whole.block = block_id;
            whole.node = node_ptr{const_cast<node_t*>(node)};
            whole.types.assign(node->output_types().begin(), node->output_types().end());
            if (auto preview = take_sql(state.resource,
                                        state.alias->kind,
                                        whole,
                                        *state.blocks,
                                        state.lookup_table,
                                        &parameters,
                                        true,
                                        false,
                                        state.clock);
                !preview.has_error()) {
                add_take(state,
                         takes,
                         static_cast<std::uint32_t>(i),
                         std::move(whole),
                         preview.value(),
                         std::pmr::vector<std::uint32_t>{state.resource});
                i += sizes[i];
                continue;
            }
            if (table_block(*node) &&
                try_offer_partial_scan(block_id, *node, order, i, parameters, state, takes)) {
                i += sizes[i];
                continue;
            }
            if (auto err = record_whole_read(block_id, *node, parameters, whole_reads, state); err.contains_error()) {
                unsaid = std::move(err);
            }
            ++i;
        }
        if (unsaid.contains_error()) {
            std::erase_if(*state.takes, [block_id](const auto& entry) { return entry.second.block == block_id; });
            state.blocks->erase(block_id);
            return unsaid;
        }
        if (takes.empty()) {
            state.blocks->erase(block_id);
        }
        return takes;
    }
} // namespace otterstax::backends
