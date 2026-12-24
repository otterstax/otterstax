// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "alias_actor.hpp"

#include "otterbrix/federation/backend_agent.hpp"
#include "otterbrix/federation/conform.hpp"
#include "otterbrix/query_generation/sql_query_generator.hpp"
#include "utility/tracy_profiler.hpp"

#include <components/casts/default_casts.hpp>
#include <components/logical_plan/node_delete.hpp>
#include <components/logical_plan/node_update.hpp>

#include <algorithm>
#include <chrono>
#include <numeric>
#include <sstream>
#include <utility>

namespace otterstax::federation {
    namespace disk = services::disk;
    using components::types::complex_logical_type;
    using components::types::logical_type;
    using components::vector::data_chunk_t;

    namespace {
        // An agent wakes the actor that issued the call when it settled the answer (wake());
        // this only bounds a wait on a future something else settles without waking it (and the
        // checkout timeout's precision).
        constexpr auto safety_interval = std::chrono::seconds(1);

        // How long the actor remembers that a statement failed (stop_statement).
        constexpr auto failure_kept = std::chrono::seconds(60);

        // storage_total_rows: an estimate is an answer (it only orders the sides of a hash join), and
        // the discovery reads no statistics, so every remote table answers the same.
        constexpr std::uint64_t estimated_rows = 1000;

        std::string savepoint_name(uint64_t sub_id) { return "s" + std::to_string(sub_id); }

        // otterbrix numbers the commands of a transaction block from 1; a statement of its own runs
        // with command 0.
        bool in_block(const components::table::transaction_data& txn) noexcept { return txn.command_id != 0; }
        std::string kind_name(backend_type_t kind) {
            switch (kind) {
                case backend_type_t::MySQL:
                    return "MySQL";
                case backend_type_t::PostgreSQL:
                    return "PostgreSQL";
                case backend_type_t::ClickHouse:
                    return "ClickHouse";
            }
            return "unknown";
        }

        bool returns_rows(const components::logical_plan::node_t& node) {
            using namespace components::logical_plan;
            if (node.type() == node_type::update_t) {
                return !static_cast<const node_update_t&>(node).returning().empty();
            }
            return node.type() == node_type::delete_t && !static_cast<const node_delete_t&>(node).returning().empty();
        }

        // Why a backend shows no plan of a statement
        std::string_view no_plan_of(backend_type_t kind, bool write) {
            switch (kind) {
                case backend_type_t::MySQL:
                case backend_type_t::PostgreSQL:
                    return {};
                case backend_type_t::ClickHouse:
                    return write ? "ClickHouse does not explain a mutation" : "";
            }
            return "the backend has no EXPLAIN";
        }
    } // namespace

    std::vector<registered_column_t> visible_columns(const registered_table_t& table, uint64_t transaction) {
        std::vector<registered_column_t> out;
        out.reserve(table.columns.size());
        for (const auto& column : table.columns) {
            const bool added_elsewhere = column.added_by && *column.added_by != transaction;
            const bool dropped_here = column.dropped_by && *column.dropped_by == transaction;
            if (!added_elsewhere && !dropped_here) {
                out.push_back(column);
            }
        }
        return out;
    }

    std::uint64_t max_rows_per_write(backend_type_t kind) noexcept {
        return kind == backend_type_t::ClickHouse ? 10000 : 1000;
    }

    alias_actor_t::alias_actor_t(std::pmr::memory_resource* resource,
                                           alias_t alias,
                                           session_id_t registration_session,
                                           backend_pool_t& backend_pool)
        : resource_(resource)
        , alias_(std::move(alias))
        , folded_name_(fold_identifier(alias_.name))
        , registration_session_(std::move(registration_session))
        , casts_(resource)
        , backend_pool_(backend_pool) {
        components::casts::register_default_casts(casts_);
        backend_pool_.add_owner(this);
        construction_error_ =
            loop_thread_.start<alias_actor_t, &alias_actor_t::loop_body>(resource_,
                                                                                   "otterstax_backend",
                                                                                   this);
    }

    alias_actor_t::~alias_actor_t() {
        running_.store(false, std::memory_order_release);
        wake();
        loop_thread_.join();
        in_flight_.clear();
        reads_.clear();
        // The pool outlives the actor (backend_group_t declares it first): its pins and waiters must
        // not name a destroyed owner.
        backend_pool_.drop_owner(this);
        std::lock_guard guard(mutex_);
        for (auto* raw : inbox_) {
            actor_zeta::mailbox::message_ptr drained{raw};
        }
        inbox_.clear();
    }

    components::planner::backend_address_t alias_actor_t::backend_address() noexcept {
        return components::planner::backend_address_t{folded_name_, address(), max_rows_per_write(alias_.kind)};
    }

    // ---- the loop (manager_disk_t::loop_body's shape) ----

    std::pair<bool, actor_zeta::detail::enqueue_result>
    alias_actor_t::enqueue_impl(actor_zeta::mailbox::message_ptr msg) {
        {
            std::lock_guard guard(mutex_);
            inbox_.push_back(msg.release());
            poked_ = true;
        }
        cv_.notify_one();
        return {false, actor_zeta::detail::enqueue_result::success};
    }

    void alias_actor_t::wake() noexcept {
        {
            std::lock_guard guard(mutex_);
            poked_ = true;
        }
        cv_.notify_one();
    }

    void alias_actor_t::loop_body() {
        while (running_.load(std::memory_order_acquire)) {
            // Query pool state BEFORE taking actor mutex_ to preserve lock order (pool -> actor).
            const bool has_idle_excess = backend_pool_.has_idle_excess();
            const auto idle_timeout = backend_pool_.idle_timeout();
            std::deque<actor_zeta::mailbox::message*> arrived;
            {
                std::unique_lock lock(mutex_);
                auto woken = [this] { return poked_ || !running_.load(std::memory_order_acquire); };
                if (in_flight_.empty() && reads_.empty() && !has_idle_excess) {
                    cv_.wait(lock, woken);
                } else {
                    auto wait_bound = std::chrono::duration_cast<std::chrono::milliseconds>(safety_interval);
                    if (idle_timeout.count() > 0 && idle_timeout < wait_bound) {
                        wait_bound = std::max(idle_timeout, std::chrono::milliseconds{10});
                    }
                    cv_.wait_for(lock, wait_bound, woken);
                }
                loop_passes_.fetch_add(1, std::memory_order_relaxed);
                poked_ = false;
                arrived.swap(inbox_);
            }
            if (!running_.load(std::memory_order_acquire)) {
                for (auto* raw : arrived) {
                    actor_zeta::mailbox::message_ptr drained{raw};
                }
                return;
            }
            const auto now = std::chrono::steady_clock::now();
            backend_pool_.expire_waiters(now);
            backend_pool_.reap_idle(now);
            // The message stays in its slot: the coroutine holds a raw pointer to it across suspensions.
            for (auto* raw : arrived) {
                in_flight_.emplace_back();
                in_flight_.back().msg = actor_zeta::mailbox::message_ptr{raw};
                in_flight_.back().behavior = behavior(in_flight_.back().msg.get());
            }
            bool progress = true;
            while (progress) {
                progress = settle_reads();
                for (auto& entry : in_flight_) {
                    if (entry.behavior.is_awaited_ready()) {
                        if (auto continuation = entry.behavior.take_awaited_continuation()) {
                            continuation.resume();
                            progress = true;
                            break;
                        }
                    }
                }
                in_flight_.remove_if([](const in_flight_t& entry) { return entry.behavior.done(); });
            }
        }
    }

    actor_zeta::behavior_t alias_actor_t::behavior(actor_zeta::mailbox::message* msg) {
        switch (msg->command()) {
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_fetch_next_batch>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_fetch_next_batch, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_close_cursor>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_close_cursor, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_total_rows>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_total_rows, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_append>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_append, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_update>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_update, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_delete_rows>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_delete_rows, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::create_storage_disk>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::create_storage_disk, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::mark_storage_dropped_many>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::mark_storage_dropped_many, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::add_storage_column>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::add_storage_column, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::stamp_column_dropped>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::stamp_column_dropped, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_prepare>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_prepare, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_release_prepared>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_release_prepared, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::abort_transaction>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::abort_transaction, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_offer>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_offer, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_run_block>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_run_block, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_close_block>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_close_block, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_release_block>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_release_block, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::storage_run_write>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::storage_run_write, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::discover>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::discover, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::end_session>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::end_session, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::fail_statement>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::fail_statement, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::begin_explain>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::begin_explain, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::end_explain>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::end_explain, msg);
                break;
            case actor_zeta::msg_id<alias_actor_t, &alias_actor_t::explain_insert>:
                co_await actor_zeta::dispatch(this, &alias_actor_t::explain_insert, msg);
                break;
            default:
                break;
        }
    }

    // ---- the host's side ----

    void alias_actor_t::set_peers(std::vector<alias_actor_t*> peers) {
        std::lock_guard guard(peers_mutex_);
        peers_ = std::move(peers);
    }

    void alias_actor_t::set_names_table(oid_t oid) {
        std::lock_guard guard(tables_mutex_);
        names_table_ = oid;
    }

    void alias_actor_t::load_tables(std::vector<registered_table_t> tables) {
        std::lock_guard guard(tables_mutex_);
        for (auto& table : tables) {
            const auto oid = table.oid;
            tables_[oid] = std::move(table);
        }
    }

    void alias_actor_t::stage_table(registered_table_t table) {
        std::lock_guard guard(tables_mutex_);
        auto key = fold_identifier(table.name.to_string());
        staged_tables_[std::move(key)] = std::move(table);
    }

    void alias_actor_t::stage_column(oid_t table, std::string name, std::string remote, std::string remote_type) {
        std::lock_guard guard(tables_mutex_);
        staged_columns_[{table, std::move(name)}] = {std::move(remote), std::move(remote_type)};
    }

    void alias_actor_t::unstage_table(const qualified_name_t& name) {
        std::lock_guard guard(tables_mutex_);
        staged_tables_.erase(fold_identifier(name.to_string()));
    }

    void alias_actor_t::unstage_column(oid_t table, const std::string& name) {
        std::lock_guard guard(tables_mutex_);
        staged_columns_.erase({table, name});
    }

    std::optional<registered_table_t> alias_actor_t::table(oid_t oid) const {
        std::lock_guard guard(tables_mutex_);
        auto found = tables_.find(oid);
        if (found == tables_.end()) {
            return std::nullopt;
        }
        return found->second;
    }

    // ---- helpers (loop thread) ----

    core::error_t alias_actor_t::error(core::error_code_t code, const std::string& what) const {
        return core::error_t{code, std::pmr::string{what, resource_}};
    }

    bool alias_actor_t::owns(const qualified_name_t& name) const {
        return fold_identifier(name.connection.t) == folded_name_;
    }

    std::optional<registered_table_t> alias_actor_t::table_locked(oid_t oid) const { return table(oid); }

    qualified_name_t alias_actor_t::generator_target(const registered_table_t& table) const {
        return generator_name(alias_.kind, remote_table_name_t{table.container, table.container, table.remote});
    }

    alias_actor_t::participant_t& alias_actor_t::participant(const components::table::transaction_data& txn,
                                                             const session_id_t& session) {
        auto [found, inserted] = transactions_.try_emplace(txn.transaction_id);
        if (inserted) {
            found->second.session = session;
            found->second.first_command = txn.command_id;
        }
        return found->second;
    }

    std::optional<uint64_t> alias_actor_t::pin_of(const components::table::transaction_data& txn,
                                                       const session_id_t& session) {
        if (alias_.kind == backend_type_t::ClickHouse) {
            return std::nullopt;
        }
        // A read of a statement of its own takes any agent; inside a block, or once the transaction
        // wrote, it reads on the transaction's agent (its own writes).
        auto found = transactions_.find(txn.transaction_id);
        const bool pinned = found != transactions_.end() && found->second.pinned;
        if (!in_block(txn) && !pinned) {
            return std::nullopt;
        }
        participant(txn, session).pinned = true;
        return txn.transaction_id;
    }

    std::vector<alias_actor_t::step_t>
    alias_actor_t::before_statement(const components::table::transaction_data& txn, const session_id_t& session) {
        std::vector<step_t> steps;
        if (alias_.kind == backend_type_t::ClickHouse) {
            return steps;
        }
        // A block is one backend transaction from its first statement on, a read included: a MySQL
        // REPEATABLE READ snapshot (and a PostgreSQL one) holds only inside a transaction.
        auto& state = participant(txn, session);
        state.pinned = true;
        if (!state.began) {
            state.began = true;
            steps.push_back(step_t{transaction_step_t::begin, {}, {}, true});
        }
        // Before ANY statement of the level, a read too: a PostgreSQL statement that fails aborts the
        // backend transaction, and only a ROLLBACK TO a savepoint set before it recovers it.
        const auto level = txn.sub_id;
        if (level > 0 && std::none_of(state.savepoints.begin(), state.savepoints.end(), [level](const savepoint_t& s) {
                return s.sub_id == level;
            })) {
            state.savepoints.push_back(savepoint_t{level, txn.command_id});
            steps.push_back(step_t{transaction_step_t::savepoint, savepoint_name(level), {}, true});
        }
        return steps;
    }

    void alias_actor_t::end_tables(uint64_t transaction, bool committed) {
        std::vector<oid_t> forget;
        std::vector<oid_t> created;
        if (auto found = transactions_.find(transaction); found != transactions_.end()) {
            forget = found->second.forget;
            created = found->second.created;
        }
        std::lock_guard guard(tables_mutex_);
        for (auto& [oid, table] : tables_) {
            auto& columns = table.columns;
            columns.erase(std::remove_if(columns.begin(),
                                         columns.end(),
                                         [&](const registered_column_t& c) {
                                             const auto& gone = committed ? c.dropped_by : c.added_by;
                                             return gone && *gone == transaction;
                                         }),
                          columns.end());
            for (auto& column : columns) {
                if (column.added_by == transaction) {
                    column.added_by.reset();
                }
                if (column.dropped_by == transaction) {
                    column.dropped_by.reset();
                }
            }
        }
        for (auto oid : committed ? forget : created) {
            tables_.erase(oid);
        }
    }

    // ---- failures ----

    std::optional<alias_actor_t::statement_key_t>
    alias_actor_t::statement_of(const components::table::transaction_data& txn) noexcept {
        if (txn.transaction_id == 0) {
            return std::nullopt;
        }
        return statement_key_t{txn.transaction_id, txn.command_id};
    }

    core::error_t alias_actor_t::failure_of(const std::optional<statement_key_t>& statement) const {
        if (statement) {
            if (auto found = failed_.find(*statement); found != failed_.end()) {
                return core::error_on(resource_, found->second.why);
            }
        }
        return core::error_t::no_error();
    }

    bool alias_actor_t::stop_statement(const statement_key_t& statement, const core::error_t& why) {
        const auto now = std::chrono::steady_clock::now();
        std::erase_if(failed_, [now](const auto& entry) { return now - entry.second.at > failure_kept; });
        if (!failed_.try_emplace(statement, failed_statement_t{core::error_on(resource_, why), now}).second) {
            return false;
        }
        backend_pool_.cancel_statement(this, statement, why);
        for (auto& read : reads_) {
            if (!read.answered && read.statement == statement) {
                read.answered = true;
                read.promise.set_value(core::error_on(resource_, why));
            }
        }
        return true;
    }

    void alias_actor_t::report_failure(const std::optional<statement_key_t>& statement, const core::error_t& why) {
        // A failure told by a peer comes back here through the reads it answered: it is known, not told again.
        if (!statement || !stop_statement(*statement, why)) {
            return;
        }
        std::lock_guard guard(peers_mutex_);
        for (auto* peer : peers_) {
            if (peer != this) {
                static_cast<void>(actor_zeta::send(peer,
                                                   &alias_actor_t::fail_statement,
                                                   statement->transaction,
                                                   statement->command,
                                                   core::error_on(peer->resource(), why)));
            }
        }
    }

    bool alias_actor_t::settle_reads() {
        bool settled = false;
        for (auto it = reads_.begin(); it != reads_.end();) {
            if (!it->rows.is_ready()) {
                ++it;
                continue;
            }
            settled = true;
            if (!it->answered) {
                rows_answer_t answer =
                    it->rows.failed()
                        ? rows_answer_t{error(core::error_code_t::io_error,
                                              "connection \"" + alias_.name + "\" dropped a read")}
                        : std::move(it->rows).take_ready();
                if (answer.has_error() && !it->rows.failed()) {
                    answer = rows_answer_t{backend_pool_.alias_error(alias_.name, answer.error())};
                }
                // Before the slot is freed: the next one it serves may be a read of this statement.
                if (answer.has_error()) {
                    report_failure(it->statement, answer.error());
                }
                if (!it->answered) {
                    it->promise.set_value(std::move(answer));
                }
            }
            const auto slot = it->slot;
            it = reads_.erase(it);
            backend_pool_.release(slot, false);
        }
        return settled;
    }

    // ---- the agents ----

    alias_actor_t::unique_future<core::result_wrapper_t<slot_id_t>>
    alias_actor_t::acquire_slot(std::optional<uint64_t> transaction,
                                const session_id_t& session,
                                bool ending,
                                std::optional<statement_key_t> statement) {
        if (auto failed = failure_of(statement); failed.contains_error()) {
            actor_zeta::promise<core::result_wrapper_t<slot_id_t>> promise(resource_);
            auto future = promise.get_future();
            promise.set_value(std::move(failed));
            return future;
        }
        if (transaction && !ending) {
            // A transaction whose connection closed ended on the backend (end_session): an agent it
            // took now would be pinned to it with nobody left to end it.
            if (auto found = transactions_.find(*transaction); found != transactions_.end() && found->second.closed) {
                actor_zeta::promise<core::result_wrapper_t<slot_id_t>> promise(resource_);
                auto future = promise.get_future();
                promise.set_value(error(core::error_code_t::connection_closed, "the connection is closed"));
                return future;
            }
        }
        const auto timeout = std::chrono::milliseconds{checkout_timeout_ms_.load(std::memory_order_relaxed)};
        lease_request_t request{this, transaction, session, ending, timeout, alias_.name, statement};
        return backend_pool_.acquire(request);
    }

    template<typename Method, typename... Args>
    auto alias_actor_t::dispatch_to_pool(std::optional<uint64_t> transaction,
                                         const session_id_t& session,
                                         bool ending,
                                         Method method,
                                         Args&&... args) {
        using future_t = std::invoke_result_t<Method, backend_agent_t*, std::decay_t<Args>..., alias_actor_t*>;
        using value_t = typename actor_zeta::type_traits::is_unique_future<future_t>::value_type;
        if (transaction && !ending) {
            // A transaction whose connection closed ended on the backend (end_session): an agent it
            // took now would be pinned to it with nobody left to end it.
            if (auto found = transactions_.find(*transaction); found != transactions_.end() && found->second.closed) {
                actor_zeta::promise<value_t> promise(resource_);
                auto future = promise.get_future();
                promise.set_value(error(core::error_code_t::connection_closed, "the connection is closed"));
                return future;
            }
        }
        const auto timeout = std::chrono::milliseconds{checkout_timeout_ms_.load(std::memory_order_relaxed)};
        lease_request_t request{this, transaction, session, ending, timeout, alias_.name, std::nullopt};
        return backend_pool_.execute(std::move(request), method, std::forward<Args>(args)...);
    }

    alias_actor_t::unique_future<core::error_t>
    alias_actor_t::run_steps(uint64_t transaction,
                             session_id_t session,
                             std::vector<step_t> steps,
                             std::optional<statement_key_t> statement) {
        for (auto& step : steps) {
            if (step.step) {
                const bool ends = *step.step == transaction_step_t::commit ||
                                  *step.step == transaction_step_t::rollback || *step.step == transaction_step_t::unpin;
                // An end of a transaction that holds no agent has nothing to end.
                if (ends && !backend_pool_.pinned(this, transaction)) {
                    continue;
                }
                auto slot = co_await acquire_slot(transaction, session, ends);
                if (slot.has_error()) {
                    co_return slot.error();
                }
                auto refused = co_await backend_pool_.send_on_slot(slot.value(),
                                                                   this,
                                                                   &backend_agent_t::step,
                                                                   *step.step,
                                                                   std::move(step.savepoint));
                if (refused.contains_error()) {
                    refused = backend_pool_.alias_error(alias_.name, std::move(refused));
                    // Before the slot is freed: a read of this statement may wait for it.
                    report_failure(statement, refused);
                }
                backend_pool_.release(slot.value(), ends);
                if (refused.contains_error()) {
                    co_return refused;
                }
                continue;
            }
            auto written = co_await write(step.pinned ? std::optional<uint64_t>{transaction} : std::nullopt,
                                          session,
                                          std::move(step.sql),
                                          write_kind_t::insert);
            if (written.has_error()) {
                co_return written.error();
            }
        }
        co_return core::error_t::no_error();
    }

    alias_actor_t::unique_future<alias_actor_t::rows_answer_t>
    alias_actor_t::read(std::optional<uint64_t> transaction,
                        session_id_t session,
                        std::optional<statement_key_t> statement,
                        std::string sql,
                        std::vector<std::optional<std::string>> declared,
                        std::vector<complex_logical_type> types,
                        core::date::time_zone_t timezone,
                        bool as_answered) {
        auto slot = co_await acquire_slot(transaction, session, false, statement);
        if (slot.has_error()) {
            co_return slot.error();
        }
        // The statement may have failed between the slot's release and this resume.
        if (auto failed = failure_of(statement); failed.contains_error()) {
            backend_pool_.release(slot.value(), false);
            co_return failed;
        }
        actor_zeta::promise<rows_answer_t> promise(resource_);
        auto answer = promise.get_future();
        auto sent = backend_pool_.send_on_slot(slot.value(),
                                               this,
                                               &backend_agent_t::read,
                                               sql,
                                               std::move(declared),
                                               backend_pool_.metadata());
        reads_.push_back(running_read_t{slot.value(), statement, std::move(sent), std::move(promise)});
        // Settled by the agent's answer (settle_reads, which frees the slot) or the statement's failure.
        auto rows = co_await std::move(answer);
        if (rows.has_error()) {
            co_return rows.error();
        }
        if (as_answered) {
            co_return std::move(rows.value());
        }
        for (auto& chunk : rows.value()) {
            if (auto refused = conform_to_result(resource_, casts_, sql, types, timezone, chunk);
                refused.contains_error()) {
                co_return refused;
            }
        }
        co_return std::move(rows.value());
    }

    alias_actor_t::unique_future<core::result_wrapper_t<write_answer_t>>
    alias_actor_t::write(std::optional<uint64_t> transaction,
                              session_id_t session,
                              std::string sql,
                              write_kind_t kind,
                              bool strict_store,
                              qualified_name_t table) {
        co_return co_await dispatch_to_pool(transaction,
                                            session,
                                            false,
                                            &backend_agent_t::write,
                                            std::move(sql),
                                            kind,
                                            strict_store,
                                            std::move(table));
    }

    disk::fetch_batch_t alias_actor_t::open_cursor(std::vector<data_chunk_t> chunks,
                                                        std::vector<complex_logical_type> types) {
        const auto id = next_cursor_id_++;
        cursors_.emplace(id, cursor_t{std::move(chunks), 0, 0, std::move(types)});
        // A cursor just opened is there.
        return std::move(next_page(id).value());
    }

    core::result_wrapper_t<disk::fetch_batch_t> alias_actor_t::next_page(uint64_t cursor_id) {
        auto found = cursors_.find(cursor_id);
        if (found == cursors_.end()) {
            return error(core::error_code_t::invalid_parameter,
                         "the backend of OtterStax has no cursor " + std::to_string(cursor_id));
        }
        auto& cursor = found->second;
        while (cursor.chunk < cursor.chunks.size() && cursor.offset >= cursor.chunks[cursor.chunk].size()) {
            ++cursor.chunk;
            cursor.offset = 0;
        }
        if (cursor.chunk == cursor.chunks.size()) {
            // The end: an empty page of the cursor's columns, and the cursor is gone.
            std::pmr::vector<complex_logical_type> types{cursor.types.begin(), cursor.types.end(), resource_};
            auto empty = std::make_unique<data_chunk_t>(resource_, types, 1);
            empty->set_cardinality(0);
            cursors_.erase(found);
            return disk::fetch_batch_t{std::move(empty), cursor_id};
        }
        const auto& source = cursor.chunks[cursor.chunk];
        const auto count =
            std::min<std::uint64_t>(source.size() - cursor.offset, components::vector::DEFAULT_VECTOR_CAPACITY);
        auto page = std::make_unique<data_chunk_t>(source.partial_copy(resource_, cursor.offset, count));
        cursor.offset += count;
        return disk::fetch_batch_t{std::move(page), cursor_id};
    }

    std::pmr::vector<data_chunk_t> alias_actor_t::returned_rows(std::vector<data_chunk_t> chunks) {
        std::pmr::vector<data_chunk_t> out{resource_};
        for (const auto& chunk : chunks) {
            for (std::uint64_t offset = 0; offset < chunk.size();
                 offset += components::vector::DEFAULT_VECTOR_CAPACITY) {
                const auto count =
                    std::min<std::uint64_t>(chunk.size() - offset, components::vector::DEFAULT_VECTOR_CAPACITY);
                out.push_back(chunk.partial_copy(resource_, offset, count));
            }
        }
        return out;
    }

    disk::host_rows_t alias_actor_t::names_insert(const registered_table_t& table,
                                                       std::span<const registered_column_t> columns,
                                                       bool with_table) const {
        disk::host_rows_t rows{};
        rows.insert = std::pmr::vector<data_chunk_t>{resource_};
        rows.delete_keys = std::pmr::vector<data_chunk_t>{resource_};
        {
            std::lock_guard guard(tables_mutex_);
            rows.table = names_table_;
        }
        if (rows.table == components::catalog::INVALID_OID) {
            return rows; // no host table (a stack without the registration): nothing to keep
        }
        std::pmr::vector<complex_logical_type> types{resource_};
        for (std::size_t i = 0; i < remote_names_layout::count; ++i) {
            complex_logical_type type{i < remote_names_layout::remote_name ? logical_type::OID : logical_type::TEXT};
            type.set_alias(std::string{remote_names_layout::names[i]});
            types.push_back(std::move(type));
        }
        const std::size_t total = columns.size() + (with_table ? 1 : 0);
        std::size_t written = 0;
        while (written < total) {
            const auto count = std::min<std::size_t>(total - written, components::vector::DEFAULT_VECTOR_CAPACITY);
            data_chunk_t chunk(resource_, types, count);
            for (std::size_t row = 0; row < count; ++row) {
                const auto at = written + row;
                const bool table_row = with_table && at == 0;
                const auto* column = table_row ? nullptr : &columns[at - (with_table ? 1 : 0)];
                chunk.set_value(remote_names_layout::table_oid, row, table.oid);
                // The table's own row has no column: attoid 0, as pg_attribute numbers none so.
                chunk.set_value(remote_names_layout::attoid, row, table_row ? oid_t{} : column->attoid);
                chunk.set_value(remote_names_layout::remote_name,
                                row,
                                std::string_view{table_row ? table.remote : column->remote});
                if (table_row) {
                    chunk.set_value(remote_names_layout::remote_container, row, std::string_view{table.container});
                } else {
                    chunk.data[remote_names_layout::remote_container].set_null(row, true);
                }
                if (table_row || column->remote_type.empty()) {
                    chunk.data[remote_names_layout::remote_type].set_null(row, true);
                } else {
                    chunk.set_value(remote_names_layout::remote_type, row, std::string_view{column->remote_type});
                }
            }
            chunk.set_cardinality(count);
            rows.insert.push_back(std::move(chunk));
            written += count;
        }
        return rows;
    }

    disk::host_rows_t alias_actor_t::names_delete(std::size_t key_column, std::span<const oid_t> keys) const {
        disk::host_rows_t rows{};
        rows.insert = std::pmr::vector<data_chunk_t>{resource_};
        rows.delete_keys = std::pmr::vector<data_chunk_t>{resource_};
        {
            std::lock_guard guard(tables_mutex_);
            rows.table = names_table_;
        }
        if (rows.table == components::catalog::INVALID_OID || keys.empty()) {
            return rows;
        }
        rows.delete_column = key_column;
        complex_logical_type type{logical_type::OID};
        type.set_alias(std::string{remote_names_layout::names[key_column]});
        std::pmr::vector<complex_logical_type> types{resource_};
        types.push_back(type);
        for (std::size_t written = 0; written < keys.size(); written += components::vector::DEFAULT_VECTOR_CAPACITY) {
            const auto count =
                std::min<std::size_t>(keys.size() - written, components::vector::DEFAULT_VECTOR_CAPACITY);
            data_chunk_t chunk(resource_, types, count);
            for (std::size_t row = 0; row < count; ++row) {
                chunk.set_value(0, row, keys[written + row]);
            }
            chunk.set_cardinality(count);
            rows.delete_keys.push_back(std::move(chunk));
        }
        return rows;
    }

    namespace {
        // engine column name -> the backend's spelling and the declared type.
        sql_gen::column_map_t column_map_of(const registered_table_t& table) {
            sql_gen::column_map_t map;
            for (const auto& column : table.columns) {
                map.emplace(column.name, sql_gen::remote_column_t{column.remote, column.type});
            }
            return map;
        }

        std::vector<std::string> remote_columns_of(const registered_table_t& table) {
            std::vector<std::string> out;
            out.reserve(table.columns.size());
            for (const auto& column : table.columns) {
                out.push_back(column.remote);
            }
            return out;
        }

        // The type ClickHouse's reads hold a column to (ch_to_chunk's declared types).
        std::optional<std::string> declared_type(const registered_column_t& column) {
            if (column.remote_type.empty()) {
                return std::nullopt;
            }
            return column.remote_type;
        }

        complex_logical_type named(const registered_column_t& column) {
            auto type = column.type;
            type.set_alias(column.name);
            return type;
        }

        // Where a table is on the backend when the client's CREATE names it: the database (MySQL /
        // ClickHouse) or schema (PostgreSQL) of a table already registered beside it, as spelled
        // there, else the name as written.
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
    } // namespace

    // ---- storage_contract ----

    alias_actor_t::unique_future<core::result_wrapper_t<disk::fetch_batch_t>>
    alias_actor_t::storage_fetch_next_batch(session_id_t session,
                                            oid_t table_oid,
                                            uint64_t cursor_id,
                                            int64_t limit,
                                            std::vector<size_t> projected_cols,
                                            components::table::transaction_data txn) {
        const auto statement = statement_of(txn);
        {
            OTX_ZONE_N("alias_actor::storage_fetch_next_batch");
            if (cursor_id != 0) {
                co_return next_page(cursor_id);
            }
            if (auto failed = failure_of(statement); failed.contains_error()) {
                co_return failed;
            }
        }
        auto page = co_await open_scan(session, table_oid, limit, std::move(projected_cols), std::move(txn));
        if (page.has_error()) {
            report_failure(statement, page.error());
        }
        co_return page;
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::fetch_batch_t>>
    alias_actor_t::open_scan(session_id_t session,
                             oid_t table_oid,
                             int64_t limit,
                             std::vector<size_t> projected_cols,
                             components::table::transaction_data txn) {
        std::optional<uint64_t> transaction;
        std::vector<step_t> steps;
        std::string sql;
        std::vector<std::optional<std::string>> declared;
        std::vector<complex_logical_type> types;
        {
            OTX_ZONE_N("alias_actor::open_scan");
            auto table = table_locked(table_oid);
            if (!table) {
                co_return error(core::error_code_t::undefined_object,
                                "the backend of OtterStax has no table of oid " +
                                    std::to_string(static_cast<std::uint32_t>(table_oid)));
            }
            // projected_cols are positions among the columns of the transaction's snapshot.
            table->columns = visible_columns(*table, txn.transaction_id);
            std::vector<std::size_t> positions{projected_cols.begin(), projected_cols.end()};
            if (positions.empty()) {
                for (std::size_t i = 0; i < table->columns.size(); ++i) {
                    positions.push_back(i);
                }
            }
            for (auto position : positions) {
                if (position >= table->columns.size()) {
                    co_return error(core::error_code_t::protocol_violation,
                                    "a scan of \"" + table->name.to_string() + "\" asked for column " +
                                        std::to_string(position) + " of " + std::to_string(table->columns.size()));
                }
                types.push_back(named(table->columns[position]));
                declared.push_back(declared_type(table->columns[position]));
            }
            const auto map = column_map_of(*table);
            const auto all = remote_columns_of(*table);
            const sql_gen::statement_target_t target{generator_target(*table), {}, &map, nullptr, all, {}};
            auto generated =
                sql_gen::generate_table_read(alias_.kind, target, positions, {}, nullptr, limit, resource_);
            if (generated.has_error()) {
                co_return generated.error();
            }
            sql = std::move(generated.value());
            transaction = pin_of(txn, session);
            if (transaction) {
                steps = before_statement(txn, session);
            }
        }
        if (!steps.empty()) {
            auto refused = co_await run_steps(txn.transaction_id, session, std::move(steps), statement_of(txn));
            if (refused.contains_error()) {
                co_return refused;
            }
        }
        // The contract hands a scan its session and transaction only, no execution context: no
        // session time zone reaches it, so a read of a table is conformed in UTC (the zone otterbrix's
        // own timestamps carry); a taken block (storage_run_block) has the session's.
        auto rows = co_await read(transaction, session, statement_of(txn), std::move(sql), std::move(declared), types, {});
        if (rows.has_error()) {
            co_return rows.error();
        }
        co_return open_cursor(std::move(rows.value()), std::move(types));
    }

    alias_actor_t::unique_future<void>
    alias_actor_t::storage_close_cursor(session_id_t, oid_t, uint64_t cursor_id) {
        OTX_ZONE_N("alias_actor::storage_close_cursor");
        cursors_.erase(cursor_id);
        co_return;
    }

    alias_actor_t::unique_future<core::result_wrapper_t<uint64_t>>
    alias_actor_t::storage_total_rows(session_id_t, oid_t) {
        OTX_ZONE_N("alias_actor::storage_total_rows");
        co_return estimated_rows;
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::write_receipt_t>>
    alias_actor_t::storage_append(execution_context_t ctx,
                                       oid_t table_oid,
                                       std::pmr::vector<oid_t> attoids,
                                       std::pmr::vector<data_chunk_t> data,
                                       disk::insert_defaults_t defaults,
                                       bool returning) {
        std::optional<uint64_t> transaction;
        std::vector<step_t> steps;
        std::vector<std::string> statements;
        std::vector<complex_logical_type> types;
        {
            OTX_ZONE_N("alias_actor::storage_append");
            auto table = table_locked(table_oid);
            if (!table) {
                co_return error(core::error_code_t::undefined_object,
                                "the backend of OtterStax has no table of oid " +
                                    std::to_string(static_cast<std::uint32_t>(table_oid)));
            }
            if (auto refused = refused_write(ctx, returning); refused.contains_error()) {
                co_return refused;
            }
            table->columns = visible_columns(*table, ctx.txn.transaction_id);
            // `attoids` name every column of the table, the chunk's in order. A column the statement did not
            // name is left out of the INSERT: the backend fills its own DEFAULT.
            //
            // One column of the INSERT as the backend receives it: its spelling there, the column of the
            // data chunk that carries it, and the statement's rows (absolute) whose cell is DEFAULT.
            struct column_write_t {
                std::string_view name;
                std::size_t chunk_index;
                std::vector<uint64_t> default_rows;
            };
            std::vector<column_write_t> write_columns;
            std::string_view first_column;
            for (std::size_t i = 0; i < attoids.size(); ++i) {
                auto column = std::find_if(table->columns.begin(), table->columns.end(), [&](const auto& c) {
                    return c.attoid == attoids[i];
                });
                if (column == table->columns.end()) {
                    co_return error(core::error_code_t::undefined_column,
                                    "table \"" + table->name.to_string() + "\" has no column of attoid " +
                                        std::to_string(static_cast<std::uint32_t>(attoids[i])));
                }
                if (i == 0) {
                    first_column = column->remote;
                }
                if (std::find(defaults.omitted_columns.begin(), defaults.omitted_columns.end(), attoids[i]) !=
                    defaults.omitted_columns.end()) {
                    continue;
                }
                std::vector<uint64_t> rows;
                for (const auto& cells : defaults.default_cells) {
                    if (cells.attoid == attoids[i]) {
                        rows.insert(rows.end(), cells.rows.begin(), cells.rows.end());
                    }
                }
                std::sort(rows.begin(), rows.end());
                write_columns.push_back({column->remote, i, std::move(rows)});
            }
            // The statement's row the message's first is: the rows its earlier messages brought.
            uint64_t first_row = 0;
            {
                uint64_t brought = 0;
                for (const auto& chunk : data) {
                    brought += chunk.size();
                }
                auto& progress = inserts_[ctx.session];
                if (progress.transaction != ctx.txn.transaction_id || progress.command != ctx.txn.command_id ||
                    progress.table != table_oid) {
                    progress = insert_progress_t{ctx.txn.transaction_id, ctx.txn.command_id, table_oid, 0};
                }
                first_row = progress.next_row_offset;
                progress.next_row_offset += brought;
            }
            const auto all = remote_columns_of(*table);
            for (const auto& column : table->columns) {
                types.push_back(named(column));
            }
            const auto name = generator_target(*table);
            for (const auto& chunk : data) {
                if (chunk.size() == 0) {
                    continue;
                }
                const uint64_t chunk_first = first_row;
                const uint64_t end_row = chunk_first + chunk.size();
                // A column DEFAULT in every row of the chunk is left out: the backend fills its own
                // DEFAULT (the ClickHouse boundary is stated once, in generate_insert_rows).
                std::vector<sql_gen::insert_column_t> chunk_columns;
                for (const auto& column : write_columns) {
                    uint64_t defaults_in_chunk = 0;
                    const uint64_t* previous = nullptr;
                    for (auto it =
                             std::lower_bound(column.default_rows.begin(), column.default_rows.end(), chunk_first);
                         it != column.default_rows.end() && *it < end_row;
                         ++it) {
                        if (previous == nullptr || *it != *previous) {
                            ++defaults_in_chunk;
                            previous = &*it;
                        }
                    }
                    if (defaults_in_chunk == chunk.size()) {
                        continue;
                    }
                    chunk_columns.push_back({column.name, column.chunk_index, column.default_rows});
                }
                first_row = end_row;
                // Every value DEFAULT: no dialect takes an empty column list, so the first column is named,
                // DEFAULT in every row (ClickHouse takes no DEFAULT cell: refused below).
                std::vector<uint64_t> every_row;
                if (chunk_columns.empty() && !attoids.empty() && alias_.kind != backend_type_t::ClickHouse) {
                    every_row.resize(chunk.size());
                    std::iota(every_row.begin(), every_row.end(), chunk_first);
                    chunk_columns.push_back({first_column, 0, every_row});
                }
                if (chunk_columns.empty()) {
                    co_return error(core::error_code_t::unimplemented_yet,
                                    "INSERT into remote table \"" + table->name.to_string() +
                                        "\" that writes no column (DEFAULT VALUES) is not supported");
                }
                auto sql = sql_gen::generate_insert_rows(alias_.kind,
                                                         name,
                                                         chunk_columns,
                                                         chunk,
                                                         resource_,
                                                         returning ? std::span<const std::string>{all}
                                                                   : std::span<const std::string>{},
                                                         sql_gen::insert_defaults_t{chunk_first});
                if (sql.has_error()) {
                    co_return sql.error();
                }
                statements.push_back(std::move(sql.value()));
            }
            if (alias_.kind != backend_type_t::ClickHouse && !statements.empty()) {
                steps = before_statement(ctx.txn, ctx.session);
                transaction = ctx.txn.transaction_id;
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused;
            }
        }
        disk::write_receipt_t receipt{0, 0, false, std::pmr::vector<data_chunk_t>{resource_}};
        std::vector<data_chunk_t> returned;
        for (auto& sql : statements) {
            if (returning) {
                auto rows =
                    co_await read(transaction, ctx.session, std::nullopt, std::move(sql), {}, types, ctx.session_tz);
                if (rows.has_error()) {
                    co_return rows.error();
                }
                for (auto& chunk : rows.value()) {
                    receipt.count += chunk.size();
                    returned.push_back(std::move(chunk));
                }
                continue;
            }
            auto written = co_await write(transaction, ctx.session, std::move(sql), write_kind_t::insert);
            if (written.has_error()) {
                co_return written.error();
            }
            receipt.count += written.value().count;
            // The statement's first generated id: a later chunk's rows were generated after.
            if (receipt.generated_id == 0) {
                receipt.generated_id = written.value().generated_id;
            }
        }
        receipt.returned = returned_rows(std::move(returned));
        co_return std::move(receipt);
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::update_receipt_t>>
    alias_actor_t::storage_update(execution_context_t,
                                       oid_t table_oid,
                                       std::pmr::vector<components::vector::vector_t>,
                                       std::pmr::vector<data_chunk_t>,
                                       bool) {
        OTX_ZONE_N("alias_actor::storage_update");
        auto table = table_locked(table_oid);
        co_return error(core::error_code_t::unimplemented_yet,
                        "UPDATE of remote table \"" +
                            (table ? table->name.to_string() : std::to_string(static_cast<std::uint32_t>(table_oid))) +
                            "\" runs only as one statement of its backend: OtterStax numbers no remote row");
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::write_receipt_t>>
    alias_actor_t::storage_delete_rows(execution_context_t,
                                            oid_t table_oid,
                                            components::table::row_id_batch_t,
                                            bool) {
        OTX_ZONE_N("alias_actor::storage_delete_rows");
        auto table = table_locked(table_oid);
        co_return error(core::error_code_t::unimplemented_yet,
                        "DELETE of remote table \"" +
                            (table ? table->name.to_string() : std::to_string(static_cast<std::uint32_t>(table_oid))) +
                            "\" runs only as one statement of its backend: OtterStax numbers no remote row");
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::ddl_reply_t>>
    alias_actor_t::create_storage_disk(execution_context_t ctx,
                                            oid_t table_oid,
                                            oid_t,
                                            qualified_name_t name,
                                            std::vector<components::table::column_definition_t> columns,
                                            bool) {
        std::vector<step_t> steps;
        disk::host_rows_t rows{};
        registered_table_t table;
        std::optional<std::string> undo; // what drops the table again on MySQL / ClickHouse
        {
            OTX_ZONE_N("alias_actor::create_storage_disk");
            if (!owns(name)) {
                co_return error(core::error_code_t::undefined_object,
                                "connection \"" + name.connection.t + "\" has no backend in OtterStax");
            }
            const bool registration = ctx.session == registration_session_;
            table.oid = table_oid;
            table.name = name;
            std::optional<registered_table_t> staged;
            {
                std::lock_guard guard(tables_mutex_);
                if (registration) {
                    auto it = staged_tables_.find(fold_identifier(name.to_string()));
                    if (it != staged_tables_.end()) {
                        staged = std::move(it->second);
                        staged_tables_.erase(it);
                    }
                }
                table.container = staged ? staged->container : container_of(tables_, alias_.kind, name);
                table.remote = staged ? staged->remote : name.collection.t;
            }
            for (const auto& column : columns) {
                registered_column_t registered{column.attoid(), column.name(), column.type(), column.name()};
                if (staged) {
                    for (const auto& spelled : staged->columns) {
                        if (spelled.name == column.name()) {
                            registered.remote = spelled.remote;
                            registered.remote_type = spelled.remote_type;
                        }
                    }
                }
                table.columns.push_back(std::move(registered));
            }
            rows = names_insert(table, table.columns, true);
            if (!registration) {
                std::vector<sql_gen::remote_column_t> remote_columns;
                for (const auto& column : table.columns) {
                    remote_columns.push_back(sql_gen::remote_column_t{column.remote, column.type});
                }
                auto sql = sql_gen::generate_create_table(alias_.kind,
                                                          generator_target(table),
                                                          remote_columns,
                                                          resource_);
                if (sql.has_error()) {
                    co_return sql.error();
                }
                if (alias_.kind == backend_type_t::PostgreSQL) {
                    // In the statement's backend transaction: COMMIT at prepare, ROLLBACK at abort.
                    steps = before_statement(ctx.txn, ctx.session);
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), true});
                } else {
                    // MySQL / ClickHouse DDL commits at once: once it ran, an abort drops the table
                    // again (a CREATE the backend refused created nothing to drop).
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), false});
                    auto drop = sql_gen::generate_drop_table(alias_.kind, generator_target(table), resource_);
                    if (drop.has_error()) {
                        co_return drop.error();
                    }
                    undo = std::move(drop.value());
                }
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused;
            }
        }
        {
            OTX_ZONE_N("alias_actor::create_storage_disk::created");
            auto& state = participant(ctx.txn, ctx.session);
            state.created.push_back(table_oid);
            if (undo) {
                state.on_abort.push_back(std::move(*undo));
            }
            std::lock_guard guard(tables_mutex_);
            tables_[table_oid] = std::move(table);
        }
        co_return disk::ddl_reply_t{false, std::move(rows)};
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::ddl_reply_t>>
    alias_actor_t::mark_storage_dropped_many(execution_context_t ctx,
                                                  std::pmr::vector<oid_t> table_oids,
                                                  std::pmr::vector<qualified_name_t>) {
        OTX_ZONE_N("alias_actor::mark_storage_dropped_many");
        const bool registration = ctx.session == registration_session_;
        for (auto oid : table_oids) {
            auto table = table_locked(oid);
            if (!table) {
                continue; // a table whose spelling OtterStax lost: only the catalog's rows go
            }
            auto& state = participant(ctx.txn, ctx.session);
            state.forget.push_back(oid);
            if (registration) {
                continue;
            }
            // The DROP waits for the COMMIT: until then a ROLLBACK keeps the table on both sides.
            auto drop = sql_gen::generate_drop_table(alias_.kind, generator_target(*table), resource_);
            if (drop.has_error()) {
                co_return drop.error();
            }
            state.at_prepare.push_back(std::move(drop.value()));
        }
        co_return disk::ddl_reply_t{false, names_delete(remote_names_layout::table_oid, table_oids)};
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::ddl_reply_t>>
    alias_actor_t::add_storage_column(execution_context_t ctx,
                                           oid_t table_oid,
                                           components::table::column_definition_t column) {
        std::vector<step_t> steps;
        disk::host_rows_t rows{};
        registered_column_t added{column.attoid(), column.name(), column.type(), column.name()};
        std::optional<std::string> undo; // what drops the column again on MySQL / ClickHouse
        {
            OTX_ZONE_N("alias_actor::add_storage_column");
            auto table = table_locked(table_oid);
            if (!table) {
                co_return error(core::error_code_t::undefined_object,
                                "the backend of OtterStax has no table of oid " +
                                    std::to_string(static_cast<std::uint32_t>(table_oid)));
            }
            const bool registration = ctx.session == registration_session_;
            // The transaction's own until it ended (end_tables).
            added.added_by = ctx.txn.transaction_id;
            if (registration) {
                std::lock_guard guard(tables_mutex_);
                auto it = staged_columns_.find({table_oid, column.name()});
                if (it != staged_columns_.end()) {
                    added.remote = std::move(it->second.first);
                    added.remote_type = std::move(it->second.second);
                    staged_columns_.erase(it);
                }
            }
            rows = names_insert(*table, std::span<const registered_column_t>{&added, 1}, false);
            if (!registration) {
                const auto name = generator_target(*table);
                auto sql = sql_gen::generate_add_column(alias_.kind,
                                                        name,
                                                        sql_gen::remote_column_t{added.remote, added.type},
                                                        resource_);
                if (sql.has_error()) {
                    co_return sql.error();
                }
                if (alias_.kind == backend_type_t::PostgreSQL) {
                    steps = before_statement(ctx.txn, ctx.session);
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), true});
                } else {
                    steps.push_back(step_t{std::nullopt, {}, std::move(sql.value()), false});
                    auto drop = sql_gen::generate_drop_column(alias_.kind, name, added.remote, resource_);
                    if (drop.has_error()) {
                        co_return drop.error();
                    }
                    undo = std::move(drop.value());
                }
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused; // an ADD the backend refused added nothing: nothing to undo
            }
        }
        {
            OTX_ZONE_N("alias_actor::add_storage_column::added");
            auto& state = participant(ctx.txn, ctx.session);
            if (undo) {
                state.on_abort.push_back(std::move(*undo));
            }
            std::lock_guard guard(tables_mutex_);
            if (auto found = tables_.find(table_oid); found != tables_.end()) {
                found->second.columns.push_back(std::move(added));
            }
        }
        co_return disk::ddl_reply_t{false, std::move(rows)};
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::ddl_reply_t>>
    alias_actor_t::stamp_column_dropped(execution_context_t ctx, oid_t table_oid, oid_t attoid) {
        OTX_ZONE_N("alias_actor::stamp_column_dropped");
        auto table = table_locked(table_oid);
        if (!table) {
            co_return error(core::error_code_t::undefined_object,
                            "the backend of OtterStax has no table of oid " +
                                std::to_string(static_cast<std::uint32_t>(table_oid)));
        }
        auto column = std::find_if(table->columns.begin(), table->columns.end(), [attoid](const auto& c) {
            return c.attoid == attoid;
        });
        if (column != table->columns.end()) {
            {
                // Kept until the transaction ended: every other transaction still sees it, and the
                // scans number their columns by what they see (end_tables).
                std::lock_guard guard(tables_mutex_);
                for (auto& kept : tables_[table_oid].columns) {
                    if (kept.attoid == attoid) {
                        kept.dropped_by = ctx.txn.transaction_id;
                    }
                }
            }
            if (ctx.session != registration_session_) {
                auto drop = sql_gen::generate_drop_column(alias_.kind,
                                                          generator_target(*table),
                                                          column->remote,
                                                          resource_);
                if (drop.has_error()) {
                    co_return drop.error();
                }
                participant(ctx.txn, ctx.session).at_prepare.push_back(std::move(drop.value()));
            } else {
                static_cast<void>(participant(ctx.txn, ctx.session));
            }
        }
        const oid_t keys[] = {attoid};
        co_return disk::ddl_reply_t{false, names_delete(remote_names_layout::attoid, keys)};
    }

    alias_actor_t::unique_future<core::error_t> alias_actor_t::storage_prepare(execution_context_t ctx,
                                                                                         std::pmr::set<oid_t>) {
        std::vector<step_t> steps;
        bool commits = false;
        {
            OTX_ZONE_N("alias_actor::storage_prepare");
            auto found = transactions_.find(ctx.txn.transaction_id);
            if (found == transactions_.end()) {
                co_return core::error_t::no_error();
            }
            auto& state = found->second;
            if (state.closed) {
                // Rolled back with its connection (end_session): nothing of it can commit.
                co_return error(core::error_code_t::connection_closed, "the connection is closed");
            }
            const bool transactional = alias_.kind != backend_type_t::ClickHouse;
            for (auto& sql : state.at_prepare) {
                if (transactional && !state.began) {
                    state.began = true;
                    state.pinned = true;
                    steps.push_back(step_t{transaction_step_t::begin, {}, {}, true});
                }
                steps.push_back(step_t{std::nullopt, {}, std::move(sql), transactional});
            }
            state.at_prepare.clear();
            commits = state.began;
            if (commits) {
                steps.push_back(step_t{transaction_step_t::commit, {}, {}, true});
            }
            // While the COMMIT runs the end is otterbrix's: a close of the connection leaves it alone.
            state.preparing = !steps.empty();
        }
        if (!steps.empty()) {
            auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
            if (auto found = transactions_.find(ctx.txn.transaction_id); found != transactions_.end()) {
                found->second.preparing = false;
            }
            if (refused.contains_error()) {
                // The transaction stays as it is: otterbrix answers a refused prepare with an abort,
                // which rolls the backend transaction back, frees its agent (an ended COMMIT freed it
                // already) and runs the compensations.
                co_return refused;
            }
        }
        {
            OTX_ZONE_N("alias_actor::storage_prepare::committed");
            if (auto found = transactions_.find(ctx.txn.transaction_id); found != transactions_.end()) {
                auto& state = found->second;
                state.began = false;
                // The COMMIT freed the agent; a transaction that held one without BEGIN keeps it until
                // its release (unpin).
                if (commits) {
                    state.pinned = false;
                }
                state.savepoints.clear();
                state.on_abort.clear();
                state.prepared = true;
            }
        }
        co_return core::error_t::no_error();
    }

    alias_actor_t::unique_future<void> alias_actor_t::storage_release_prepared(execution_context_t ctx,
                                                                                         std::pmr::set<oid_t>) {
        std::vector<step_t> steps;
        {
            OTX_ZONE_N("alias_actor::storage_release_prepared");
            auto found = transactions_.find(ctx.txn.transaction_id);
            if (found == transactions_.end()) {
                co_return;
            }
            auto& state = found->second;
            if (state.closed) {
                // It ended with its connection (end_session).
                transactions_.erase(found);
                co_return;
            }
            end_tables(ctx.txn.transaction_id, state.prepared);
            if (state.prepared) {
                // A transaction that held its agent without BEGIN keeps it until here.
                if (state.pinned) {
                    steps.push_back(step_t{transaction_step_t::unpin, {}, {}, true});
                }
            } else {
                // Never prepared: what it did goes (a block that only read ends its backend
                // transaction too).
                steps = rollback_steps(state);
            }
            transactions_.erase(found);
        }
        // Nothing awaits a release: a refusal here only loses the agent's session state (an ending
        // step frees the agent whatever its answer, run_steps).
        static_cast<void>(co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps)));
        co_return;
    }

    alias_actor_t::unique_future<core::error_t>
    alias_actor_t::abort_transaction(execution_context_t ctx,
                                     components::table::revert_from_t from,
                                     std::pmr::set<oid_t>) {
        std::vector<step_t> steps;
        {
            OTX_ZONE_N("alias_actor::abort_transaction");
            auto found = transactions_.find(ctx.txn.transaction_id);
            if (found == transactions_.end()) {
                co_return core::error_t::no_error();
            }
            auto& state = found->second;
            // Everything the backend transaction did is undone: the whole transaction, or the statement it
            // began with (nothing of the block came before it here, and no later ROLLBACK may name this
            // connection, so its agent is freed now).
            const bool whole = from.covers(0, state.first_command);
            if (state.closed) {
                // It ended with its connection (end_session): otterbrix's abort only forgets it.
                if (whole) {
                    transactions_.erase(found);
                }
                co_return core::error_t::no_error();
            }
            if (whole) {
                end_tables(ctx.txn.transaction_id, false);
                steps = rollback_steps(state);
                transactions_.erase(found);
            } else {
                // ROLLBACK TO the oldest backend savepoint `from` covers: every write it covers came after
                // it (a level's savepoint is set before its first statement, and a level below
                // from.sub_id runs nothing while its savepoint stands). It stays; the ones set after it go.
                auto oldest =
                    std::find_if(state.savepoints.begin(), state.savepoints.end(), [&from](const savepoint_t& s) {
                        return from.covers(s.sub_id, s.command_id);
                    });
                if (state.began && oldest != state.savepoints.end()) {
                    steps.push_back(
                        step_t{transaction_step_t::rollback_to_savepoint, savepoint_name(oldest->sub_id), {}, true});
                    state.savepoints.erase(std::next(oldest), state.savepoints.end());
                } else if (state.began && from.command_id != 0) {
                    // One statement after others of its level: the backend has no point to go back to. Its
                    // writes go with the transaction, which otterbrix rolls back after such a failure; a
                    // ROLLBACK here would take the block's earlier writes with them.
                    co_return error(core::error_code_t::unimplemented_yet,
                                    "connection \"" + alias_.name +
                                        "\" cannot undo one statement of a transaction block: it is undone with the "
                                        "transaction");
                }
            }
        }
        co_return co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
    }

    alias_actor_t::unique_future<core::result_wrapper_t<std::pmr::vector<disk::block_take_t>>>
    alias_actor_t::storage_offer(execution_context_t ctx,
                                 components::logical_plan::detached_block_t block,
                                 components::vector::storage_parameters parameters) {
        const bool explains = explaining_.contains(ctx.session);
        std::vector<whole_read_t> whole_reads;
        std::size_t first_scan = 0;
        auto takes = [&] {
            OTX_ZONE_N("alias_actor::storage_offer");
            auto taken = offer_block(ctx,
                                     std::make_unique<components::logical_plan::detached_block_t>(std::move(block)),
                                     parameters,
                                     explains ? &whole_reads : nullptr);
            if (explains && !taken.has_error()) {
                auto& scans = explaining_[ctx.session];
                first_scan = scans.size();
                for (const auto& read : whole_reads) {
                    scans.push_back({read.relation, alias_.name + " (" + kind_name(alias_.kind) + ")", {}});
                }
            }
            return taken;
        }();
        if (!explains || takes.has_error()) {
            co_return std::move(takes);
        }
        core::error_t refused = core::error_t::no_error();
        for (auto& take : takes.value()) {
            std::string sql;
            std::string expected;
            bool write = false;
            {
                OTX_ZONE_N("alias_actor::storage_offer::take");
                const auto& taken = takes_.at(std::string{take.request});
                write = taken.write;
                auto types = taken.types;
                if (write && returns_rows(*taken.node)) {
                    if (const auto table = table_locked(taken.node->table_oid())) {
                        for (const auto& column : visible_columns(*table, ctx.txn.transaction_id)) {
                            types.push_back(named(column));
                        }
                    }
                }
                if (!write || !types.empty()) {
                    expected = otterstax::explain::columns_text(types);
                } else if (alias_.kind == backend_type_t::ClickHouse) {
                    expected = std::string{otterstax::explain::uncounted_mutation};
                } else {
                    expected = "the number of rows changed";
                }
                auto generated = take_sql(taken, &parameters, false, returns_rows(*taken.node), session_is_utc(ctx));
                if (generated.has_error()) {
                    refused = generated.error();
                    break;
                }
                sql = std::move(generated.value());
            }
            auto lines = co_await explain_statement(ctx, std::move(sql), std::move(expected), write);
            if (lines.has_error()) {
                refused = lines.error();
                break;
            }
            take.explain.clear();
            const auto target = alias_.name + " (" + kind_name(alias_.kind) + ")";
            take.explain.emplace_back((std::string{otterstax::explain::pushed_prefix} + target).c_str());
            for (const auto& line : lines.value()) {
                take.explain.emplace_back(line.c_str());
            }
        }
        for (std::size_t i = 0; i < whole_reads.size() && !refused.contains_error(); ++i) {
            auto& read = whole_reads[i];
            auto lines = co_await explain_statement(ctx, std::move(read.sql), otterstax::explain::columns_text(read.types), false);
            if (lines.has_error()) {
                refused = lines.error();
                break;
            }
            if (auto found = explaining_.find(ctx.session); found != explaining_.end()) {
                found->second[first_scan + i].lines = std::move(lines.value());
            }
        }
        if (refused.contains_error()) {
            OTX_ZONE_N("alias_actor::storage_offer::refused");
            report_failure(statement_of(ctx.txn), refused);
            if (!takes.value().empty()) {
                forget_block(takes_.at(std::string{takes.value().front().request}).block);
            }
            co_return refused;
        }
        co_return std::move(takes);
    }

    void alias_actor_t::forget_block(uint64_t block) {
        std::erase_if(takes_, [block](const auto& entry) { return entry.second.block == block; });
        blocks_.erase(block);
    }

    alias_actor_t::unique_future<core::result_wrapper_t<std::vector<std::string>>>
    alias_actor_t::explain_statement(execution_context_t ctx,
                                     std::string sql,
                                     std::string expected,
                                     bool write) {
        std::vector<std::string> lines;
        std::optional<uint64_t> transaction;
        std::vector<step_t> steps;
        {
            OTX_ZONE_N("alias_actor::explain_statement");
            lines.push_back("Remote SQL: " + sql);
            lines.push_back("Expected: " + expected);
            if (const auto why = no_plan_of(alias_.kind, write); !why.empty()) {
                lines.push_back("Remote plan: not available, " + std::string{why});
                co_return lines;
            }
            transaction = pin_of(ctx.txn, ctx.session);
            if (transaction) {
                steps = before_statement(ctx.txn, ctx.session);
            }
        }
        if (!steps.empty()) {
            auto refused =
                co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps), statement_of(ctx.txn));
            if (refused.contains_error()) {
                co_return refused;
            }
        }
        const auto request = "EXPLAIN " + sql;
        auto rows = co_await read(transaction, ctx.session, statement_of(ctx.txn), request, {}, {}, {}, true);
        if (rows.has_error()) {
            co_return rows.error();
        }
        OTX_ZONE_N("alias_actor::explain_statement::answer");
        lines.push_back("Remote plan:");
        for (auto& chunk : rows.value()) {
            std::vector<complex_logical_type> texts;
            std::vector<std::string> names;
            for (std::uint64_t c = 0; c < chunk.column_count(); ++c) {
                const auto& type = chunk.data[c].type();
                names.push_back(type.has_alias() ? type.alias() : std::string{});
                texts.emplace_back(logical_type::TEXT, names.back());
            }
            if (auto refused = conform_to_result(resource_, casts_, request, texts, {}, chunk);
                refused.contains_error()) {
                co_return refused;
            }
            for (std::uint64_t r = 0; r < chunk.size(); ++r) {
                // PostgreSQL and ClickHouse answer the text of a plan, MySQL a row of named cells.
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
        co_return lines;
    }

    alias_actor_t::unique_future<void> alias_actor_t::begin_explain(session_id_t session) {
        OTX_ZONE_N("alias_actor::begin_explain");
        explaining_[session].clear();
        co_return;
    }

    alias_actor_t::unique_future<std::vector<otterstax::explain::scan_t>>
    alias_actor_t::end_explain(session_id_t session) {
        OTX_ZONE_N("alias_actor::end_explain");
        std::vector<otterstax::explain::scan_t> scans;
        if (auto found = explaining_.find(session); found != explaining_.end()) {
            scans = std::move(found->second);
            explaining_.erase(found);
        }
        co_return scans;
    }

    alias_actor_t::unique_future<core::result_wrapper_t<otterstax::explain::scan_t>>
    alias_actor_t::explain_insert(std::string relation, otterstax::explain::insert_t insert) {
        OTX_ZONE_N("alias_actor::explain_insert");
        std::optional<registered_table_t> table;
        {
            std::lock_guard guard(tables_mutex_);
            for (const auto& [oid, registered] : tables_) {
                if (fold_identifier(registered.name.to_string()) == fold_identifier(relation)) {
                    table = registered;
                }
            }
        }
        if (!table) {
            co_return error(core::error_code_t::undefined_object,
                            "the backend of OtterStax has no table \"" + relation + "\"");
        }
        const auto& all = table->columns;
        std::vector<const registered_column_t*> written;
        if (insert.columns.empty()) {
            for (std::size_t i = 0; i < std::min(all.size(), insert.width.value_or(all.size())); ++i) {
                written.push_back(&all[i]);
            }
        }
        for (const auto& name : insert.columns) {
            const auto column = std::find_if(all.begin(), all.end(), [&](const auto& c) { return c.name == name; });
            if (column == all.end()) {
                co_return error(core::error_code_t::undefined_column,
                                "table \"" + relation + "\" has no column \"" + name + "\"");
            }
            written.push_back(&*column);
        }
        // otterbrix hands the rows over in the table's order of columns, without a column DEFAULT in every row.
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
        // The generator's own statement over one row, whose values are then left out.
        std::pmr::vector<complex_logical_type> types(resource_);
        std::vector<sql_gen::insert_column_t> columns;
        for (const auto* column : sent) {
            columns.push_back({column->remote, types.size(), {}});
            types.push_back(named(*column));
        }
        data_chunk_t row(resource_, types, 1);
        for (std::size_t i = 0; i < types.size(); ++i) {
            if (types[i].type() == logical_type::TIMESTAMP || types[i].type() == logical_type::TIMESTAMP_TZ) {
                // A ClickHouse INSERT of a date and time names a setting before its VALUES.
                row.data[i].data<std::int64_t>()[0] = 0;
            } else {
                row.data[i].set_null(0, true);
            }
        }
        row.set_cardinality(1);
        const auto remote = remote_columns_of(*table);
        auto sql = sql_gen::generate_insert_rows(alias_.kind,
                                                 generator_target(*table),
                                                 columns,
                                                 row,
                                                 resource_,
                                                 insert.returning ? std::span<const std::string>{remote}
                                                                  : std::span<const std::string>{});
        if (sql.has_error()) {
            co_return sql.error();
        }
        const std::string values = "VALUES (";
        const std::string returning = insert.returning ? ") RETURNING " : ");";
        auto& text = sql.value();
        const auto from = text.find(values) + values.size();
        text.replace(from, text.rfind(returning) - from, "...");
        text.replace(text.rfind(returning), 1, "), ...");

        std::vector<complex_logical_type> answered;
        for (const auto& column : all) {
            answered.push_back(named(column));
        }
        otterstax::explain::scan_t out;
        out.relation = std::move(relation);
        out.connection = alias_.name + " (" + kind_name(alias_.kind) + ")";
        out.lines = {"Remote SQL: " + text,
                     "Values: " + otterstax::explain::columns_text({types.data(), types.size()}) + "; at most " +
                         std::to_string(std::min<std::uint64_t>(max_rows_per_write(alias_.kind),
                                                               components::vector::DEFAULT_VECTOR_CAPACITY)) +
                         " rows in a statement",
                     "Expected: " + (insert.returning ? otterstax::explain::columns_text(answered)
                                                      : std::string{"the number of rows inserted"}),
                     "Remote plan: not asked for, the backend only stores the rows"};
        co_return out;
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::fetch_batch_t>>
    alias_actor_t::storage_run_block(execution_context_t ctx,
                                     std::pmr::string request,
                                     uint64_t cursor_id,
                                     components::vector::storage_parameters parameters) {
        const auto statement = statement_of(ctx.txn);
        {
            OTX_ZONE_N("alias_actor::storage_run_block");
            if (cursor_id != 0) {
                co_return next_page(cursor_id);
            }
            if (auto failed = failure_of(statement); failed.contains_error()) {
                co_return failed;
            }
        }
        auto page = co_await open_block(std::move(ctx), std::move(request), std::move(parameters));
        if (page.has_error()) {
            report_failure(statement, page.error());
        }
        co_return page;
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::fetch_batch_t>>
    alias_actor_t::open_block(execution_context_t ctx,
                              std::pmr::string request,
                              components::vector::storage_parameters parameters) {
        std::optional<uint64_t> transaction;
        std::vector<step_t> steps;
        std::string sql;
        std::vector<std::optional<std::string>> declared;
        std::vector<complex_logical_type> types;
        {
            OTX_ZONE_N("alias_actor::open_block");
            auto found = takes_.find(std::string{request});
            if (found == takes_.end()) {
                co_return error(core::error_code_t::internal_error,
                                "the backend of OtterStax has no take \"" + std::string{request} + "\"");
            }
            const auto& take = found->second;
            auto generated = take_sql(take, &parameters, false, false, session_is_utc(ctx));
            if (generated.has_error()) {
                co_return generated.error();
            }
            sql = std::move(generated.value());
            types = take.types;
            if (!take.table_read && alias_.kind == backend_type_t::ClickHouse) {
                // A relation taken whole: an answer column under the name of a column of one of its
                // tables and of that column's type is that column (a derived table's `props` AS
                // `props`), declared with ClickHouse's own type of it — the wire carries no Tuple
                // field names, and the page must be the registered type (ch_to_chunk reads a
                // declared type only where the wire column represents it).
                const auto& block = *blocks_.at(take.block);
                for (const auto& type : take.types) {
                    std::optional<std::string> found;
                    const auto name = type.has_alias() ? type.alias() : std::string{};
                    for (const auto& detached : block.tables) {
                        auto table = table_locked(detached.oid);
                        if (!table || found) {
                            continue;
                        }
                        for (const auto& column : visible_columns(*table, ctx.txn.transaction_id)) {
                            if (column.name == name && !column.remote_type.empty() && column.type == type) {
                                found = column.remote_type;
                                break;
                            }
                        }
                    }
                    declared.push_back(std::move(found));
                }
            } else if (take.table_read) {
                if (auto table = table_locked(take.table)) {
                    if (take.columns.empty()) {
                        for (const auto& column : table->columns) {
                            declared.push_back(declared_type(column));
                        }
                    } else {
                        const auto seen = visible_columns(*table, ctx.txn.transaction_id);
                        for (auto position : take.columns) {
                            if (position < seen.size()) {
                                declared.push_back(declared_type(seen[position]));
                            }
                        }
                    }
                }
            }
            transaction = pin_of(ctx.txn, ctx.session);
            if (transaction) {
                steps = before_statement(ctx.txn, ctx.session);
            }
        }
        if (!steps.empty()) {
            auto refused =
                co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps), statement_of(ctx.txn));
            if (refused.contains_error()) {
                co_return refused;
            }
        }
        auto rows = co_await read(transaction,
                                  ctx.session,
                                  statement_of(ctx.txn),
                                  std::move(sql),
                                  std::move(declared),
                                  types,
                                  ctx.session_tz);
        if (rows.has_error()) {
            co_return rows.error();
        }
        co_return open_cursor(std::move(rows.value()), std::move(types));
    }

    alias_actor_t::unique_future<void> alias_actor_t::storage_close_block(execution_context_t,
                                                                                    uint64_t cursor_id) {
        OTX_ZONE_N("alias_actor::storage_close_block");
        cursors_.erase(cursor_id);
        co_return;
    }

    alias_actor_t::unique_future<void> alias_actor_t::storage_release_block(execution_context_t,
                                                                                      std::pmr::string request) {
        OTX_ZONE_N("alias_actor::storage_release_block");
        auto found = takes_.find(std::string{request});
        if (found != takes_.end()) {
            const auto block = found->second.block;
            takes_.erase(found);
            if (std::none_of(takes_.begin(), takes_.end(), [block](const auto& take) {
                    return take.second.block == block;
                })) {
                blocks_.erase(block);
            }
        }
        co_return;
    }

    alias_actor_t::unique_future<core::result_wrapper_t<disk::write_receipt_t>>
    alias_actor_t::storage_run_write(execution_context_t ctx,
                                          std::pmr::string request,
                                          components::vector::storage_parameters parameters,
                                          bool returning) {
        std::optional<uint64_t> transaction;
        std::vector<step_t> steps;
        std::string sql;
        write_kind_t kind = write_kind_t::update;
        qualified_name_t target;
        std::vector<complex_logical_type> types;
        sql_gen::statement_needs_t needs;
        {
            OTX_ZONE_N("alias_actor::storage_run_write");
            auto found = takes_.find(std::string{request});
            if (found == takes_.end() || !found->second.write) {
                co_return error(core::error_code_t::internal_error,
                                "the backend of OtterStax has no write take \"" + std::string{request} + "\"");
            }
            const auto& take = found->second;
            if (auto refused = refused_write(ctx, returning); refused.contains_error()) {
                co_return refused;
            }
            kind = take.node->type() == components::logical_plan::node_type::delete_t ? write_kind_t::delete_
                                                                                      : write_kind_t::update;
            auto generated = take_sql(take, &parameters, false, returning, session_is_utc(ctx), &needs);
            if (generated.has_error()) {
                co_return generated.error();
            }
            sql = std::move(generated.value());
            if (const auto table = table_locked(take.node->table_oid())) {
                target = generator_target(*table);
                if (returning) {
                    for (const auto& column : visible_columns(*table, ctx.txn.transaction_id)) {
                        types.push_back(named(column));
                    }
                }
            }
            if (alias_.kind != backend_type_t::ClickHouse) {
                steps = before_statement(ctx.txn, ctx.session);
                transaction = ctx.txn.transaction_id;
            }
        }
        if (!steps.empty()) {
            if (auto refused = co_await run_steps(ctx.txn.transaction_id, ctx.session, std::move(steps));
                refused.contains_error()) {
                co_return refused;
            }
        }
        disk::write_receipt_t receipt{0, 0, false, std::pmr::vector<data_chunk_t>{resource_}};
        if (returning) {
            auto rows =
                co_await read(transaction, ctx.session, std::nullopt, std::move(sql), {}, types, ctx.session_tz);
            if (rows.has_error()) {
                co_return rows.error();
            }
            for (const auto& chunk : rows.value()) {
                receipt.count += chunk.size();
            }
            receipt.returned = returned_rows(std::move(rows.value()));
            co_return std::move(receipt);
        }
        auto written =
            co_await write(transaction, ctx.session, std::move(sql), kind, needs.strict_store, std::move(target));
        if (written.has_error()) {
            co_return written.error();
        }
        receipt.count = written.value().count;
        co_return std::move(receipt);
    }

    // ---- the host's message ----

    alias_actor_t::unique_future<core::result_wrapper_t<discovered_tables_t>>
    alias_actor_t::discover(qualified_name_t scope) {
        // Nothing to do before the first co_await: the zone covers the work after the answer (the
        // agent's discovery has its own, backend_agent::discover).
        auto reply = co_await dispatch_to_pool(std::nullopt,
                                               registration_session_,
                                               false,
                                               &backend_agent_t::discover,
                                               std::move(scope));
        {
            OTX_ZONE_N("alias_actor::discover");
            // What a table's reads hold to may have changed (a PostgreSQL ENUM type of a new table).
            backend_pool_.bump_metadata();
        }
        co_return reply;
    }

    std::vector<alias_actor_t::step_t> alias_actor_t::rollback_steps(participant_t& state) {
        std::vector<step_t> steps;
        if (state.began) {
            steps.push_back(step_t{transaction_step_t::rollback, {}, {}, true});
        } else if (state.pinned) {
            // Pinned without a backend transaction: its agent is free again.
            steps.push_back(step_t{transaction_step_t::unpin, {}, {}, true});
        }
        // The DDL MySQL / ClickHouse committed at once, undone the last first (otterbrix runs a
        // connection's DDL in autocommit only, so a ROLLBACK TO never meets one).
        for (auto it = state.on_abort.rbegin(); it != state.on_abort.rend(); ++it) {
            steps.push_back(step_t{std::nullopt, {}, std::move(*it), false});
        }
        state.on_abort.clear();
        return steps;
    }

    alias_actor_t::unique_future<void> alias_actor_t::end_session(session_id_t session) {
        std::vector<std::pair<uint64_t, std::vector<step_t>>> ends;
        {
            OTX_ZONE_N("alias_actor::end_session");
            // Its statements waiting for an agent leave the queue: nobody waits for their answers. A
            // step that ends a transaction (a ROLLBACK otterbrix sent already) stays: given up, it would
            // leave its agent pinned.
            backend_pool_.cancel_waiters(this, session);
            inserts_.erase(session);
            explaining_.erase(session);
            for (auto& [transaction, state] : transactions_) {
                // A COMMIT that runs or ran ends as otterbrix decides (its release follows).
                if (state.session != session || state.closed || state.preparing || state.prepared) {
                    continue;
                }
                end_tables(transaction, false);
                ends.emplace_back(transaction, rollback_steps(state));
                state = participant_t{};
                state.session = session;
                state.closed = true;
            }
        }
        // On the agent the transaction holds, after the statement it runs (run_steps: an ending step
        // waits for its own agent however long, never for another).
        for (auto& [transaction, steps] : ends) {
            static_cast<void>(co_await run_steps(transaction, session, std::move(steps)));
        }
        co_return;
    }

    alias_actor_t::unique_future<void>
    alias_actor_t::fail_statement(uint64_t transaction_id, uint64_t command_id, core::error_t why) {
        OTX_ZONE_N("alias_actor::fail_statement");
        static_cast<void>(stop_statement(statement_key_t{transaction_id, command_id}, why));
        co_return;
    }

    core::error_t alias_actor_t::refused_write(const execution_context_t& ctx, bool returning) const {
        if (alias_.kind == backend_type_t::ClickHouse && in_block(ctx.txn)) {
            return error(core::error_code_t::unimplemented_yet,
                         "connection \"" + alias_.name +
                             "\" is ClickHouse, which has no transactions: a write inside a transaction block is not "
                             "supported");
        }
        // A MySQL connection is sent its RETURNING: MariaDB answers INSERT / DELETE ... RETURNING, MySQL and an
        // UPDATE answer the server's own refusal. ClickHouse's writes are mutations, which say no RETURNING.
        if (returning && alias_.kind == backend_type_t::ClickHouse) {
            return error(core::error_code_t::unimplemented_yet,
                         "RETURNING of a write to connection \"" + alias_.name + "\" (" +
                             std::string{backend_type_name(alias_.kind)} +
                             ") is not supported: a ClickHouse write answers no rows");
        }
        return core::error_t::no_error();
    }
} // namespace otterstax::federation
