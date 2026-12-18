// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax
//
// The Kafka routes through query_session_t: the objects live in the schema
// local.kafka, and an INSERT is a write to a Kafka object when the last part of
// its name is a registered object and the name, completed with the session's
// place (current_database(), current_schema()), is local.kafka.<object>. Every
// other INSERT is the engine's. No broker: the Kafka write is told by the Kafka
// manager's own refusal of rows that do not match the object's columns, which
// comes before any producer is opened.

#include "../system/session_stack.hpp"

#include <catch2/catch_all.hpp>

#include <string>

using otterstax::test::run_session_or_fail;
using otterstax::test::run_session_sql_payload;
using otterstax::test::session_stack;
using otterstax::test::with_session_stack;

namespace {
    // The answer of `sql`: the Kafka manager's (its prefix) or the engine's.
    std::string answer_of(const session_stack& s, session_hash_t id, const std::string& sql) {
        auto r = run_session_sql_payload(s, id, sql);
        REQUIRE(r.has_error());
        return std::string{r.error().what.c_str()};
    }

    bool is_kafka_write(const std::string& what) { return what.starts_with("Kafka write failed: "); }
} // namespace

TEST_CASE("session kafka: an INSERT names a Kafka object by local.kafka and the session's place") {
    with_session_stack("/tmp/test_session_kafka_routes", [](session_stack s) {
        run_session_or_fail(s,
                            5100,
                            "CREATE SOURCE s (id INT, name VARCHAR) "
                            "WITH (KAFKA_TOPIC='t', BOOTSTRAP_SERVERS='localhost:9092')");
        // The backing table is local.kafka.s: `kafka.s` from the default place.
        run_session_or_fail(s, 5101, "SELECT * FROM kafka.s");
        run_session_or_fail(s, 5102, "SELECT * FROM local.kafka.s");

        // `kafka.s` and `local.kafka.s` are the object; one column of two is
        // the Kafka manager's refusal, not the engine's.
        CHECK(is_kafka_write(answer_of(s, 5103, "INSERT INTO kafka.s (id) VALUES (1)")));
        CHECK(is_kafka_write(answer_of(s, 5104, "INSERT INTO local.kafka.s (id) VALUES (1)")));

        // `s` from local.public is local.public.s: the engine's, which has none.
        CHECK_FALSE(is_kafka_write(answer_of(s, 5105, "INSERT INTO s (id) VALUES (1)")));
        // A name that is no registered object goes to the engine whatever it is.
        CHECK_FALSE(is_kafka_write(answer_of(s, 5106, "INSERT INTO kafka.nothing (id) VALUES (1)")));

        // From the place local.kafka the bare name is the object.
        run_session_or_fail(s, 5107, "SET search_path = 'local.kafka'");
        CHECK(is_kafka_write(answer_of(s, 5108, "INSERT INTO s (id) VALUES (1)")));
        // ... and a session without a place has no `kafka.s`: the engine refuses the name.
        run_session_or_fail(s, 5110, "SET search_path = ''");
        CHECK_FALSE(is_kafka_write(answer_of(s, 5111, "INSERT INTO kafka.s (id) VALUES (1)")));
    });
}

TEST_CASE("session kafka: an EXPLAIN shows what a topic gives and is sent, and publishes nothing") {
    with_session_stack("/tmp/test_session_kafka_explain", [](session_stack s) {
        session_hash_t id = 5200;
        auto text = [&](const std::string& sql) {
            auto r = run_session_sql_payload(s, id++, sql);
            INFO(sql << " -> " << (r.has_error() ? r.error().what.c_str() : "ok"));
            REQUIRE_FALSE(r.has_error());
            std::string out;
            for (const auto& chunk : r.value().chunks) {
                for (std::uint64_t row = 0; row < chunk.size(); ++row) {
                    out += std::string{chunk.data[0].get_value<std::string_view>(row)} + "\n";
                }
            }
            return out;
        };
        run_session_or_fail(s,
                            id++,
                            "CREATE SOURCE s (id INT, name VARCHAR) "
                            "WITH (KAFKA_TOPIC='t', BOOTSTRAP_SERVERS='localhost:9092')");
        run_session_or_fail(s,
                            id++,
                            "CREATE STREAM st WITH (KAFKA_TOPIC='o', BOOTSTRAP_SERVERS='localhost:9092') "
                            "AS SELECT id, name FROM kafka.s");
        run_session_or_fail(s, id++, "CREATE TABLE kafka.plain (id INT)");

        CHECK(text("EXPLAIN SELECT id FROM kafka.s") ==
              "Result: id INTEGER\n"
              "Project  [OtterStax]\n"
              "  ->  Seq Scan on kafka.s  [OtterStax, rows received earlier from Kafka]\n");
        run_session_or_fail(s, id++, "CREATE SCHEMA other");
        run_session_or_fail(s, id++, "CREATE TABLE other.s (id INT)");
        // A table of the same name elsewhere, a client's own table beside the objects: no Kafka object.
        CHECK(text("EXPLAIN SELECT id FROM other.s").find("received") == std::string::npos);
        CHECK(text("EXPLAIN SELECT id FROM kafka.plain").find("received") == std::string::npos);

        CHECK(text("EXPLAIN INSERT INTO kafka.s (id, name) VALUES (1, 'a')") ==
              "Result: success or an error\n"
              "Kafka Insert on kafka.s  [rows computed by OtterStax, published to Kafka]\n"
              "  Sent: one JSON message per row to topic \"t\": id INTEGER, name TEXT\n"
              "  Expected: the broker's confirmation of all messages or of none, no rows\n"
              "  Remote plan: not available, Kafka runs no queries\n"
              "  ->  Values Scan  [OtterStax]\n");
        CHECK(text("EXPLAIN INSERT INTO kafka.st SELECT id, name FROM kafka.s WHERE id > 1") ==
              "Result: success or an error\n"
              "Kafka Insert on kafka.st  [rows computed by OtterStax, published to Kafka]\n"
              "  Sent: one JSON message per row to topic \"o\": id INTEGER, name TEXT\n"
              "  Expected: the broker's confirmation of each batch, no rows\n"
              "  Remote plan: not available, Kafka runs no queries\n"
              "  Continuous: the plan below runs for each batch of new messages until the stream is dropped\n"
              "  ->  Project  [OtterStax]\n"
              "        ->  Filter  [OtterStax]\n"
              "              ->  Kafka Scan on kafka.s  [messages read from Kafka]\n"
              "                    Sent: a subscription to topic \"t\"\n"
              "                    Expected: JSON messages of id INTEGER, name TEXT\n"
              "                    Remote plan: not available, Kafka runs no queries\n");
        // Nothing was registered: the one reader of `s` is the stream.
        auto queries = run_session_sql_payload(s, id++, "SELECT name FROM federation.kafka.__sources WHERE kind = 'insert'");
        REQUIRE_FALSE(queries.has_error());
        CHECK(queries.value().chunks.front().size() == 0);

        // Refused as the write itself.
        for (const std::string sql : {"INSERT INTO kafka.s (id) VALUES (1)",
                                      "INSERT INTO kafka.s SELECT * FROM kafka.s",
                                      "INSERT INTO kafka.st SELECT id FROM kafka.s"}) {
            INFO(sql);
            const auto why = answer_of(s, id++, sql);
            const auto explained = answer_of(s, id++, "EXPLAIN " + sql);
            CHECK(explained.substr(explained.find("kafka: ")) == why.substr(why.find("kafka: ")));
        }
    });
}
