#!/bin/bash

# Do not exit immediately on first failure; we aggregate failures and continue
# so the test harness can report diagnostics for all tests.
# set -e is intentionally NOT used here.

# Counter for test results
PASSED=0
FAILED=0

run_test() {
    local test_name=$1
    local test_file=$2
    local logfile
    logfile=$(mktemp /tmp/$(basename "$test_file").XXXXXX)

    echo ""
    echo "========================================="
    echo "========================================="
    echo " Running: $test_name "
    echo "========================================="
    echo "========================================="

    # Run the test and capture stdout/stderr to a temporary buffer
    python "$test_file" > "$logfile" 2>&1
    local rc=$?
    if [ $rc -eq 0 ]; then
        echo "✅ PASSED: $test_name"
        ((PASSED++))
        # Concurrency / stress tests report measurements that are worth keeping
        # in the main run log. Other tests are noisy on success — keep them quiet.
        case "$test_name" in
            Concurrency|"Stress (optional)")
                echo "--- $test_name output ---"
                cat "$logfile" || true
                echo "--- end output ---"
                ;;
        esac
        rm -f "$logfile" || true
    else
        echo "❌ FAILED: $test_name (exit code $rc)"
        ((FAILED++))
        echo "--- Last 200 lines of test output ---"
        tail -n 200 "$logfile" || true
        echo "--- end output ---"
        rm -f "$logfile" || true
    fi
}

# Wait for otterstax to be ready. There is no HTTP management port anymore —
# connections are registered from the baked-in config.yaml
# at server startup, so we just wait for a wire port to accept connections.
echo ""
echo "========================================="
echo "Waiting for OtterStax to be ready..."
echo "========================================="
./wait_for_otterstax.sh

if [ $? -ne 0 ]; then
    echo "❌ OtterStax readiness check failed!"
    exit 1
fi

# Give the server a moment to finish registering the connections read from the
# connection config file at startup.
echo "Waiting for connections to register..."
sleep 3

# Schema tests
run_test "FlightSQL Schema (MySQL backend)" "test_schema_flightsql_client_mysql_backend.py"
run_test "FlightSQL Schema (PostgreSQL backend)" "test_schema_flightsql_client_pg_backend.py"
run_test "FlightSQL Schema (ClickHouse backend)" "test_schema_flightsql_client_ch_backend.py"
run_test "Cross-backend Schema" "test_schema_cross_backend.py"
run_test "Cross-backend JOIN Schema" "test_schema_cross_backend_join.py"

# Functional tests
run_test "FlightSQL Client (MySQL backend)" "test_flightsql_client_mysql_backend.py"
run_test "FlightSQL Client (PostgreSQL backend)" "test_flightsql_client_pg_backend.py"
run_test "FlightSQL Client (ClickHouse backend)" "test_flightsql_client_ch_backend.py"
run_test "MySQL Client (MySQL backend)" "test_mysql_client_mysql_backend.py"
run_test "PostgreSQL Client (MySQL backend)" "test_pg_client_mysql_backend.py"
run_test "MySQL Client (PostgreSQL backend)" "test_mysql_client_pg_backend.py"
run_test "PostgreSQL Client (PostgreSQL backend)" "test_pg_client_pg_backend.py"
run_test "MySQL Client (ClickHouse backend)" "test_mysql_client_ch_backend.py"
run_test "PostgreSQL Client (ClickHouse backend)" "test_pg_client_ch_backend.py"
run_test "FlightSQL Client (MySQL backend, mutable)" "test_flightsql_client_mysql_backend_mutable.py"
# Row counts for LOCAL otterbrix DML — the extended-protocol path counted rows
# written to the wire, of which a DML has none. Remote-DML counts are asserted
# inside the two *_client_*_backend tests above.
run_test "PostgreSQL Client (otterbrix-local DML row counts)" "test_pg_client_otb_local_dml.py"
# >1024-row results (the engine caps a chunk at 1024) on every wire and writer:
# PG simple + extended, MySQL text + binary (COM_STMT_EXECUTE), FlightSQL DoGet,
# COPY ... TO local file and s3:// (count and row-by-row content).
run_test "Multi-chunk results (PG, MySQL, FlightSQL wires; COPY ... TO file/s3)" "test_multichunk_frontends.py"
# FlightSQL GetFlightInfo/DoGet contract over otterbrix-internal tables: the
# stream carries the schema prepare resolved (a local JOIN keeps both key
# columns), and a schema FlightInfo cannot hand out ($1 placeholder, DECIMAL
# wider than 64 bits, HUGEINT) is refused before a ticket exists.
run_test "FlightSQL Client (otterbrix-local schema contract)" "test_flightsql_client_otb_local.py"
# The PG extended protocol on the raw wire (no client library in between):
# Execute row limits / PortalSuspended, ParameterDescription, a named
# statement executed twice and after a failure, Bind refusing a malformed
# literal before BindComplete, binary result format codes in RowDescription.
run_test "PostgreSQL extended protocol (raw wire)" "test_pg_extended_protocol.py"
# The MySQL protocol on the raw wire: a result column the wire cannot encode
# (hugeint) is an ERR packet naming it, not a dropped connection, for
# COM_QUERY and COM_STMT_PREPARE; a statement prepared and abandoned at
# COM_QUIT / socket drop leaves the server serving.
run_test "MySQL wire protocol (raw socket)" "test_mysql_wire_protocol.py"
# Local transactions with PostgreSQL semantics on both wires: ROLLBACK /
# COMMIT seen from a second connection, 25P02 / refusals inside a failed
# block, the extended-protocol BEGIN, SAVEPOINT / ROLLBACK TO / RELEASE, SET
# run by the engine for the connection alone (SET autocommit included).
run_test "Transactions (PostgreSQL wire)" "test_transactions_pg_wire.py"
run_test "Transactions (MySQL wire)" "test_transactions_mysql_wire.py"
# What MySQL drivers send on their own: @@variable selects, SHOW VARIABLES /
# WARNINGS, MySQL SET forms; values escaped with a backslash (no
# NO_BACKSLASH_ESCAPES) read as values; a server-side prepared `?` running as `$n`.
run_test "MySQL driver housekeeping" "test_mysql_client_housekeeping.py"
# Flight SQL: GetTables lists local and remote tables; BEGIN by text refused.
run_test "FlightSQL Client (GetTables, BEGIN refused)" "test_flightsql_client_tables_and_transactions.py"
# Remote DML through the engine: pushed whole (MariaDB, PG, ClickHouse) or
# refused (unimplemented_yet); RETURNING on PG only; a remote write inside
# BEGIN is undone by ROLLBACK on the backend, a ClickHouse one refused.
run_test "Remote DML (pushed whole or refused, backend transactions)" "test_remote_row_dml.py"
# JOINs of one server pushed as one statement: a ClickHouse JOIN reading the
# second table's Bool (INNER and LEFT), ORDER BY a name both tables have +
# LIMIT (ClickHouse, MariaDB), PostgreSQL DISTINCT ON over a JOIN.
# Pushed JOINs
run_test "Pushed JOINs (ClickHouse Bool, shared names, DISTINCT ON)" "test_pushed_joins.py"
# SQL functions (#898) differential pushdown & fallback across PG, MariaDB, ClickHouse
run_test "SQL function pushdown & fallback (PG, MariaDB, ClickHouse)" "test_function_pushdown.py"
run_test "Pushed CASE (filtered metrics)" "test_pushed_case.py"

# Cross-backend JOIN tests
run_test "Cross-backend Queries (MySQL wire)" "test_cross_backend_queries_mysql.py"
run_test "Cross-backend Queries (PostgreSQL wire)" "test_cross_backend_queries_pg.py"

# Concurrency tests (sync-code regression net)
run_test "Concurrency" "test_concurrency.py"

# Stress tests are gated behind OTTERSTAX_RUN_STRESS=1; the script no-ops fast
# when unset, so it's cheap to always invoke it here.
run_test "Stress (optional)" "test_stress.py"

# External-table (s3/file grammar extension) tests over the MySQL wire
run_test "Schema MySQL Client (file external, all formats)" "test_schema_mysql_file.py"
run_test "Schema MySQL Client (s3 external, all formats)" "test_schema_mysql_s3.py"
run_test "MySQL Client (file external, all formats)" "test_mysql_file.py"
run_test "MySQL Client (file external, ndjson)" "test_mysql_file_ndjson.py"
run_test "MySQL Client (s3 external, all formats)" "test_mysql_s3.py"
run_test "MySQL Client (s3 streaming, format option + aborted upload)" "test_mysql_s3_stream.py"
run_test "MySQL Client (JOIN sql-backend ⋈ s3 parquet → s3 csv)" "test_mysql_join_sql_s3_to_s3.py"
run_test "MySQL Client (JOIN otterbrix-local ⋈ s3 parquet)" "test_mysql_join_otb_local_s3.py"
run_test "MySQL Client (JOIN sql backend ⋈ otterbrix-local, string key)" "test_mysql_join_otb_local_backend.py"
run_test "MySQL Client (JOIN s3 parquet ⋈ file csv ⋈ otterbrix-local)" "test_mysql_join_otb_local_s3_file.py"
# Kafka integration tests
run_test "Kafka SOURCE Ingestion (PostgreSQL wire)" "test_kafka_source_ingestion.py"
run_test "Kafka SOURCE Exactly-Once (PostgreSQL wire)" "test_kafka_exactly_once_source.py"
run_test "Kafka INSERT-Produce (PostgreSQL wire)" "test_kafka_insert_produce.py"
run_test "Kafka Continuous STREAM (PostgreSQL wire)" "test_kafka_stream.py"
run_test "Kafka STREAM Exactly-Once (PostgreSQL wire)" "test_kafka_exactly_once.py"
run_test "Kafka STREAM Write / INSERT VALUES (PostgreSQL wire)" "test_kafka_stream_write.py"
run_test "Semantic-layer connect (PostgreSQL wire)" "test_semantic_layer_connect.py"
run_test "information_schema (both wires)" "test_information_schema.py"
run_test "dbt SQL shapes (pinned)" "test_dbt_sql_shapes.py"
# NB: test_kafka_crash_recovery.py is deliberately NOT here — it is native-only
# (owns the server via Popen kill/restart). Its docker/CI variant is a separate task.

echo ""
echo "========================================="
echo "All tests completed!"
echo "========================================="

echo ""
echo "========================================="
echo "Test Summary: $PASSED passed, $FAILED failed"
echo "========================================="

if [ $FAILED -gt 0 ]; then
    exit 1
fi
