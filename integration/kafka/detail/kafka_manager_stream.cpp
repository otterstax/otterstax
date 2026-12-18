// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "integration/kafka/kafka_manager.hpp"
#include "kafka_const.hpp"
#include "kafka_poller.hpp"
#include "kafka_producer.hpp"
#include "kafka_reader.hpp"
#include "kafka_stream.hpp"
#include "types/explain_text.hpp"
#include "utility/logger.hpp"
#include "utility/tracy_profiler.hpp"

#include <components/logical_plan/node_data.hpp>
#include <components/logical_plan/param_storage.hpp>

#include <algorithm>
#include <cassert>
#include <cctype>
#include <memory_resource>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace otterstax::kafka {
    using namespace components;
    using namespace detail;

    namespace {
        // Positional type-compatibility for the INSERT-INTO-stream union guard
        bool columns_type_compatible(const std::vector<kafka_column_t>& a, const std::vector<kafka_column_t>& b) {
            if (a.size() != b.size()) {
                return false;
            }
            for (std::size_t i = 0; i < a.size(); ++i) {
                if (a[i].type.type() != b[i].type.type()) {
                    return false;
                }
            }
            return true;
        }

        std::string columns_text(const std::vector<kafka_column_t>& columns) {
            std::vector<types::complex_logical_type> types;
            for (const auto& column : columns) {
                types.push_back(column.type);
                types.back().set_alias(column.name);
            }
            return otterstax::explain::columns_text(types);
        }
    } // namespace

    actor_zeta::unique_future<cursor::cursor_t_ptr>
    KafkaManager::produce(session_hash_t id, std::string relname, logical_plan::node_ptr source) {
        co_return co_await write_rows(id, std::move(relname), std::move(source), false);
    }

    actor_zeta::unique_future<cursor::cursor_t_ptr>
    KafkaManager::add_stream_insert(session_hash_t id, std::string stream, std::string insert_sql) {
        co_return co_await insert_query(id, std::move(stream), std::move(insert_sql), false);
    }

    actor_zeta::unique_future<cursor::cursor_t_ptr>
    KafkaManager::explain_write(session_hash_t id,
                                std::string relname,
                                logical_plan::node_ptr source,
                                std::string insert_sql) {
        if (source) {
            co_return co_await write_rows(id, std::move(relname), std::move(source), true);
        }
        co_return co_await insert_query(id, std::move(relname), std::move(insert_sql), true);
    }

    actor_zeta::unique_future<cursor::cursor_t_ptr>
    KafkaManager::explained(logical_plan::execution_plan_t plan,
                            std::string object,
                            std::vector<std::string> write,
                            std::string source,
                            std::vector<std::string> read) {
        plan.explain = logical_plan::explain_type::plan;
        plan.explain_render_id = otterstax::explain::render_id;
        auto cursor = co_await send_plan(std::move(plan));
        OTX_ZONE_N("KafkaManager::explained");
        if (!cursor || cursor->is_error()) {
            co_return cursor ? cursor
                             : cursor::make_cursor(resource_,
                                                   core::error_t(core::error_code_t::internal_error,
                                                                 std::pmr::string{"kafka: null cursor", resource_}));
        }
        std::vector<std::string> out;
        out.push_back("Result: success or an error");
        out.push_back("Kafka Insert on kafka." + object + std::string{otterstax::explain::published_to_kafka});
        for (auto& line : write) {
            out.push_back("  " + line);
        }
        std::string lead = "  ->  ";
        for (const auto& line : otterstax::explain::lines_of(cursor->chunks())) {
            // The batch plan reads its messages as rows given to it.
            const auto leaf = source.empty() ? std::string::npos : line.find("Values Scan");
            if (leaf == std::string::npos) {
                out.push_back(lead + line);
            } else {
                out.push_back(lead + line.substr(0, leaf) + "Kafka Scan on kafka." + source +
                              std::string{otterstax::explain::read_from_kafka});
                for (const auto& detail : read) {
                    out.push_back(std::string(lead.size() + leaf + 2, ' ') + detail);
                }
            }
            lead = "      ";
        }
        co_return cursor::make_cursor(resource_, otterstax::explain::chunks_of(resource_, out));
    }

    actor_zeta::unique_future<cursor::cursor_t_ptr>
    KafkaManager::write_rows(session_hash_t id, std::string relname, logical_plan::node_ptr source, bool explains) {
        // What the write needs after its first co_await, copied out of the
        // registry: another coroutine of this loop may change it meanwhile.
        std::vector<kafka_column_t> columns;
        std::string topic;
        std::string bootstrap;
        {
            // The loop interleaves its coroutines on one thread: the zone closes
            // before the first co_await (root CLAUDE.md, Tracy).
            OTX_ZONE_N("KafkaManager::produce");
            log_->debug("produce id {}: object {}", id, relname);
            auto it = registry_.find(relname);
            if (it == registry_.end()) {
                co_return cursor::make_cursor(
                    resource_,
                    core::error_t(core::error_code_t::undefined_object,
                                  std::pmr::string{"kafka: INSERT into unknown object '" + relname + "'", resource_}));
            }
            const auto& options = it->second.options;
            const auto topic_it = options.find("kafka_topic");
            const auto bootstrap_it = options.find("bootstrap_servers");
            if (topic_it == options.end() || bootstrap_it == options.end()) {
                co_return cursor::make_cursor(
                    resource_,
                    core::error_t(
                        core::error_code_t::invalid_parameter,
                        std::pmr::string{"kafka: '" + relname + "' has no KAFKA_TOPIC/BOOTSTRAP_SERVERS", resource_}));
            }
            columns = it->second.columns;
            topic = topic_it->second;
            bootstrap = bootstrap_it->second;
        }

        auto mismatched = [&] {
            return cursor::make_cursor(
                resource_,
                core::error_t(core::error_code_t::datatype_mismatch,
                              std::pmr::string{"kafka: INSERT into '" + relname +
                                                   "' does not match its declared schema (column or type "
                                                   "mismatch); nothing produced",
                                               resource_}));
        };
        if (explains) {
            const auto& rows = static_cast<const logical_plan::node_data_t&>(*source);
            if (!chunk_matches_columns(resource_, rows.chunks(), columns)) {
                co_return mismatched();
            }
            // Named, not written in the co_await: gcc 11 fails on an initializer list in its operand.
            std::vector<std::string> write;
            write.push_back("Sent: one JSON message per row to topic \"" + topic + "\": " + columns_text(columns));
            write.push_back("Expected: the broker's confirmation of all messages or of none, no rows");
            write.emplace_back(otterstax::explain::no_kafka_plan);
            logical_plan::execution_plan_t plan{resource_, source, logical_plan::make_parameter_node(resource_)};
            std::string no_source;
            std::vector<std::string> no_read;
            co_return co_await explained(std::move(plan),
                                         relname,
                                         std::move(write),
                                         std::move(no_source),
                                         std::move(no_read));
        }

        // Materialise the rows by executing the insert's source subplan — no
        // table write; the topic is the store and the poller re-ingests them
        auto cursor = co_await send_plan(
            logical_plan::execution_plan_t{resource_, source, logical_plan::make_parameter_node(resource_)});
        if (!cursor || cursor->is_error()) {
            const std::string what =
                cursor ? std::string{cursor->get_error().what.c_str()} : std::string{"null cursor"};
            log_->error("kafka: produce source eval for '{}' failed: {}", relname, what);
            co_return cursor::make_cursor(
                resource_,
                core::error_t(cursor ? cursor->get_error().type : core::error_code_t::internal_error,
                              std::pmr::string{"kafka: produce source eval failed: " + what, resource_}));
        }

        // This path runs only the source subplan (no backing-table write), so the
        // engine never type-checks the rows — reject a batch that wouldn't round-trip
        // into the declared schema rather than publish junk to the topic.
        // The result spans multiple <=1024-row chunks (never combined) —
        // validate and serialize ALL of them or rows are silently dropped.
        const auto& chunks = cursor->chunks();
        if (!chunk_matches_columns(resource_, chunks, columns)) {
            co_return mismatched();
        }

        auto serialized = chunk_to_json(resource_, chunks);
        if (serialized.has_error()) {
            // chunk_matches_columns above round-tripped these very rows, so a column the
            // writer has no encoding for has already been refused. Reported as a value
            // anyway rather than produced as a record with a null in that field
            co_return cursor::make_cursor(
                resource_,
                core::error_t(serialized.error().type,
                              std::pmr::string{"kafka: INSERT into '" + relname + "' cannot be serialized: " +
                                                   serialized.error().what.c_str(),
                                               resource_}));
        }
        const auto& payloads = serialized.value();
        auto producer_r = ensure_producer(relname, bootstrap, topic);
        if (producer_r.has_error()) {
            co_return cursor::make_cursor(
                resource_,
                core::error_t(producer_r.error().type,
                              std::pmr::string{std::string{"kafka: "} + producer_r.error().what.c_str(), resource_}));
        }
        kafka_producer_t& producer = *producer_r.value();
        // Atomic batch: the whole VALUES set is one Kafka transaction. On any error,
        // abort (best-effort) and surface it — nothing partial is visible
        auto failed = [&](const core::error_t& error) {
            log_->error("kafka: produce to '{}' failed: {}", relname, error.what.c_str());
            return cursor::make_cursor(
                resource_,
                core::error_t(error.type,
                              std::pmr::string{std::string{"kafka: produce failed: "} + error.what.c_str(),
                                               resource_}));
        };
        auto abort = [&] {
            // abort itself failing is not actionable — the txn gets fenced/timed out
            if (auto status = producer.abort_transaction(TXN_TIMEOUT); !status.ok()) {
                log_->error("kafka: abort after a failed produce to '{}': {}", relname, status.error.what.c_str());
            }
        };

        if (auto status = producer.begin_transaction(); !status.ok()) {
            co_return failed(status.error); // never opened — nothing to abort
        }
        for (const auto& payload : payloads) {
            if (auto error = producer.produce(payload); error.contains_error()) {
                abort();
                co_return failed(error);
            }
        }
        if (auto status = producer.commit_transaction(TXN_TIMEOUT); !status.ok()) { // flushes + commits atomically
            abort();
            co_return failed(status.error);
        }
        log_->info("kafka: produced {} record(s) to '{}' (topic '{}')", payloads.size(), relname, topic);
        co_return cursor::make_cursor(resource_);
    }

    actor_zeta::unique_future<cursor::cursor_t_ptr>
    KafkaManager::insert_query(session_hash_t id, std::string stream, std::string insert_sql, bool explains) {
        // What the statement needs after its first co_await, copied out of the
        // registry: another coroutine of this loop may change it meanwhile.
        std::string out_topic;
        std::string out_bootstrap;
        std::string source_relname;
        std::vector<kafka_column_t> out_columns;
        bool transactional = false;
        std::string query_name;
        std::string group_id;
        std::vector<kafka_column_t> sink_columns;
        // An EXPLAIN's: the source and the plan of a batch of its messages.
        std::string source_topic;
        std::vector<kafka_column_t> source_columns;
        std::optional<logical_plan::execution_plan_t> batch;
        std::optional<actor_zeta::unique_future<cursor::cursor_t_ptr>> described;
        auto invalid = [this](const std::string& why) {
            return cursor::make_cursor(
                resource_,
                core::error_t(core::error_code_t::invalid_parameter,
                              std::pmr::string{"kafka: INSERT INTO ... SELECT invalid: " + why, resource_}));
        };
        {
            // The loop interleaves its coroutines on one thread: the zone closes
            // before the first co_await (root CLAUDE.md, Tracy).
            OTX_ZONE_N("KafkaManager::add_stream_insert");
            log_->debug("add_stream_insert id {}: INSERT INTO stream '{}'", id, stream);

            // Target must be a registered STREAM — continuous fan-in is stream-only
            // (a SELECT into a SOURCE would be a silent one-shot snapshot)
            auto sink_it = registry_.find(stream);
            if (sink_it == registry_.end()) {
                co_return cursor::make_cursor(
                    resource_,
                    core::error_t(core::error_code_t::undefined_object,
                                  std::pmr::string{"kafka: INSERT INTO unknown object '" + stream + "'", resource_}));
            }
            if (sink_it->second.op != kafka_op::create_stream) {
                co_return cursor::make_cursor(
                    resource_,
                    core::error_t(core::error_code_t::invalid_parameter,
                                  std::pmr::string{"kafka: INSERT INTO ... SELECT target '" + stream +
                                                       "' is not a STREAM; continuous fan-in is only into a STREAM",
                                                   resource_}));
            }
            const auto& sink_opts = sink_it->second.options;
            const auto topic_it = sink_opts.find("kafka_topic");
            const auto bootstrap_it = sink_opts.find("bootstrap_servers");
            if (topic_it == sink_opts.end() || bootstrap_it == sink_opts.end()) {
                co_return cursor::make_cursor(
                    resource_,
                    core::error_t(core::error_code_t::invalid_parameter,
                                  std::pmr::string{"kafka: stream '" + stream + "' has no KAFKA_TOPIC/BOOTSTRAP_SERVERS",
                                                   resource_}));
            }
            out_topic = topic_it->second;
            out_bootstrap = bootstrap_it->second;
            // Exactly-once is inherited from the target stream's TRANSACTIONAL option
            if (const auto t = sink_opts.find("transactional"); t != sink_opts.end()) {
                std::string value = t->second;
                std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) {
                    return static_cast<char>(std::tolower(c));
                });
                transactional = (value == "true");
            }

            // Compile the INSERT once: find the SELECT's source (a known kafka object)
            // and describe the output the union guard compares
            auto plan = kafka_parse_plan(resource_, insert_sql);
            if (plan.has_error()) {
                co_return invalid(plan.error().what.c_str());
            }
            auto stream_src = plan.value().sub_queries.empty()
                                  ? std::nullopt
                                  : kafka_stream_source(resource_, plan.value().sub_queries.back());
            if (!stream_src) {
                co_return invalid("SELECT has no source table");
            }
            source_relname = stream_src->source_relname;
            const auto src_it = registry_.find(source_relname);
            if (src_it == registry_.end()) {
                co_return invalid("unknown source '" + source_relname + "'");
            }
            sink_columns = sink_it->second.columns;
            if (explains) {
                source_columns = src_it->second.columns;
                if (const auto topic = src_it->second.options.find("kafka_topic");
                    topic != src_it->second.options.end()) {
                    source_topic = topic->second;
                }
                batch.emplace(stream_batch_plan(resource_,
                                                json_to_chunk(resource_, source_columns, {}),
                                                stream_src->operators,
                                                plan.value().parameters));
            }
            described.emplace(describe_stream(dispatcher_address_,
                                              resource_,
                                              src_it->second.columns,
                                              stream_src->operators,
                                              plan.value().parameters));
        }
        {
            auto columns = described_columns(resource_, co_await std::move(*described));
            if (columns.has_error()) {
                co_return invalid(columns.error().what.c_str());
            }
            out_columns = std::move(columns.value());
        }
        {
            OTX_ZONE_N("KafkaManager::add_stream_insert::register");
            for (std::size_t i = 0; i < out_columns.size(); ++i) {
                if (out_columns[i].name.empty()) {
                    co_return invalid("output column " + std::to_string(i + 1) +
                                      " has no name; alias it so the produced JSON can be keyed");
                }
            }

            // Union guard: the query's output must be positionally type-compatible with
            // the stream's schema, or the shared output topic gets incompatible records
            if (!columns_type_compatible(out_columns, sink_columns)) {
                co_return cursor::make_cursor(
                    resource_,
                    core::error_t(core::error_code_t::invalid_parameter,
                                  std::pmr::string{"kafka: INSERT INTO '" + stream +
                                                       "' SELECT output does not match the stream's schema",
                                                   resource_}));
            }
            if (!explains) {
                // An anonymous persistent query gets a unique internal name (own
                // registry_/streams_/__sources entry, consumer group + producer txn id)
                // The do-while skips any name a recovered query already holds
                do {
                    query_name = stream + "__insert__" + std::to_string(insert_query_seq_++);
                } while (registry_.count(query_name) != 0 || streams_.count(query_name) != 0);
                group_id = "otterstax_insert_" + query_name;
            }
        }
        if (explains) {
            std::vector<std::string> write;
            write.push_back("Sent: one JSON message per row to topic \"" + out_topic + "\": " +
                            columns_text(out_columns));
            write.push_back("Expected: the broker's confirmation of each batch, no rows");
            write.emplace_back(otterstax::explain::no_kafka_plan);
            write.push_back("Continuous: the plan below runs for each batch of new messages until the stream is dropped");
            std::vector<std::string> read;
            read.push_back("Sent: a subscription to topic \"" + source_topic + "\"");
            read.push_back("Expected: JSON messages of " + columns_text(source_columns));
            read.emplace_back(otterstax::explain::no_kafka_plan);
            co_return co_await explained(std::move(*batch),
                                         stream,
                                         std::move(write),
                                         source_relname,
                                         std::move(read));
        }

        // Persist first so a restart relaunches it (kind='insert'; topic/bootstrap =
        // the stream's OUT side; as_select carries the whole INSERT — the target
        // stream and the SELECT source are re-derived from it on recover()). A query
        // that cannot be persisted is not registered
        if (auto s = co_await ensure_storage(); !s || s->is_error()) {
            co_return s ? s
                        : cursor::make_cursor(resource_,
                                              core::error_t(core::error_code_t::internal_error,
                                                            std::pmr::string{"kafka: null cursor", resource_}));
        }
        if (auto persisted = co_await persist_source_meta(query_name,
                                                          "insert",
                                                          out_topic,
                                                          out_bootstrap,
                                                          group_id,
                                                          "earliest",
                                                          transactional,
                                                          insert_sql);
            !persisted || persisted->is_error()) {
            const std::string what =
                persisted ? std::string{persisted->get_error().what.c_str()} : std::string{"null cursor"};
            co_return cursor::make_cursor(
                resource_,
                core::error_t(persisted ? persisted->get_error().type : core::error_code_t::internal_error,
                              std::pmr::string{"kafka: persist metadata for insert-query '" + query_name +
                                                   "' failed: " + what,
                                               resource_}));
        }

        // Register the query as a stream-like object whose OUT side is the target
        // stream's topic — launch_stream then drives it exactly like a CREATE
        // STREAM (parse as_select -> find source -> spawn a continuous worker)
        kafka_object_t obj;
        obj.op = kafka_op::create_stream;
        obj.columns = std::move(out_columns);
        obj.options["kafka_topic"] = out_topic;
        obj.options["bootstrap_servers"] = out_bootstrap;
        obj.options["group_id"] = group_id;
        obj.options["offset_reset"] = "earliest";
        if (transactional) {
            obj.options["transactional"] = "true";
        }
        obj.as_select = insert_sql;
        obj.source = source_relname;
        register_object(query_name, std::move(obj));

        // Launch the continuous worker (no-op unless start_pollers_) and remember it
        // under its target stream for DROP-time cleanup
        launch_stream(query_name);
        stream_insert_queries_[stream].push_back(query_name);
        log_->info("kafka: added INSERT INTO query '{}' into stream '{}' (source '{}', transactional={})",
                   query_name,
                   stream,
                   source_relname,
                   transactional);
        co_return cursor::make_cursor(resource_);
    }

    core::result_wrapper_t<kafka_producer_t*> KafkaManager::ensure_producer(const std::string& name,
                                                                            const std::string& bootstrap_servers,
                                                                            const std::string& topic) {
        OTX_ZONE_N("KafkaManager::ensure_producer");
        auto it = producers_.find(name);
        if (it == producers_.end()) {
            // Transactional producer: INSERT … VALUES commits the whole batch in one
            // Kafka transaction (a crash before commit aborts it — a read-committed
            // consumer never sees a partial INSERT). Stable txn id per object for
            // producer fencing. init_transactions() needs a reachable broker
            auto created = kafka_producer_t::create({bootstrap_servers, topic, "otterstax_insert_" + name});
            if (created.has_error()) {
                return created.error();
            }
            it = producers_.emplace(name, std::make_unique<kafka_producer_t>(std::move(created.value()))).first;
            log_->info("kafka: opened transactional producer for '{}' (topic '{}')", name, topic);
        }
        return it->second.get();
    }
} // namespace otterstax::kafka
