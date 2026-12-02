#!/bin/bash

set -e  # Exit on any error

# Keep test cleanup and Tracy on the project declared in compose.test.yml.
export COMPOSE_PROJECT_NAME=otterstax-tests
# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# ---------------------------------------------------------------------------
# Tracy flag parsing
# ---------------------------------------------------------------------------
ENABLE_TRACY=false
TRACY_SEP=false
TRACY_OUTPUT_DIR=""
TRACY_FILE=""
TRACY_CAPTURE_CONTAINER=""
BUILD_JOBS=0  # 0 means use nproc inside the container

_usage() {
    cat <<'EOF'
Usage: ./docker-run-tests.sh [OPTIONS]

Run the full OtterStax integration test suite inside Docker.

Options:
  --tracy         Enable Tracy profiling. Captures a single combined profile for
                  the entire test run. Output: tracy_profiles/<timestamp>/otterstax.tracy
  --tracy-sep     Enable per-test Tracy profiling. Each test gets its own capture
                  file; otterstax is restarted between tests for a clean disconnect.
                  Output: tracy_profiles/<timestamp>/<test_name>.tracy
  -j N            Parallel jobs for the Docker image build, conan from-source deps
                  included (default: min(Docker CPUs, Docker RAM MB / 1536))
  -h, --help      Show this help message and exit

Notes:
  - --tracy and --tracy-sep are mutually exclusive; --tracy-sep takes precedence.
  - The server image must be built with Tracy support (WITH_TRACY=true) for either
    flag to produce output. The script sets this automatically.
  - Tracy output directories are never deleted by the script; old runs accumulate
    under tracy_profiles/.
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -h|--help)
            _usage
            exit 0
            ;;
        --tracy)
            ENABLE_TRACY=true
            TRACY_OUTPUT_DIR="$SCRIPT_DIR/tracy_profiles/$(date +%Y%m%d_%H%M%S)"
            TRACY_FILE="$TRACY_OUTPUT_DIR/otterstax.tracy"
            mkdir -p "$TRACY_OUTPUT_DIR"
            echo "📊 Tracy profiling enabled — output: $TRACY_OUTPUT_DIR"
            shift
            ;;
        --tracy-sep)
            ENABLE_TRACY=true
            TRACY_SEP=true
            TRACY_OUTPUT_DIR="$SCRIPT_DIR/tracy_profiles/$(date +%Y%m%d_%H%M%S)"
            mkdir -p "$TRACY_OUTPUT_DIR"
            echo "📊 Tracy per-test profiling enabled — output: $TRACY_OUTPUT_DIR"
            shift
            ;;
        -j)
            BUILD_JOBS="$2"
            shift 2
            ;;
        -j*)
            BUILD_JOBS="${1#-j}"
            shift
            ;;
        *)
            echo "Unknown option: $1" >&2
            _usage
            exit 1
            ;;
    esac
done
export BUILD_JOBS

# Ensure tracy-capture is stopped and its output noted on any exit.
_tracy_cleanup() {
    if [ -n "$TRACY_CAPTURE_CONTAINER" ]; then
        echo "📊 Tracy cleanup: stopping otterstax for clean disconnect..."
        compose stop test-otterstax 2>/dev/null || true
        # Give tracy-capture up to 10s to finalize the file after disconnect.
        for i in {1..10}; do
            docker inspect "$TRACY_CAPTURE_CONTAINER" --format '{{.State.Running}}' 2>/dev/null | grep -q true || break
            sleep 1
        done
        docker stop "$TRACY_CAPTURE_CONTAINER" 2>/dev/null || true
        docker rm   "$TRACY_CAPTURE_CONTAINER" 2>/dev/null || true
        TRACY_CAPTURE_CONTAINER=""
        [ -f "$TRACY_FILE" ] && echo "📊 Tracy file saved: $TRACY_FILE"
    fi
}
trap _tracy_cleanup EXIT INT TERM

# Detect which compose command to use (docker compose vs docker-compose)
if docker compose version >/dev/null 2>&1; then
    COMPOSE_CMD="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
    COMPOSE_CMD="docker-compose"
else
    echo "❌ Neither 'docker compose' nor 'docker-compose' is available. Please install Docker Compose."
    exit 1
fi

compose() {
    $COMPOSE_CMD -f compose.test.yml "$@"
}

compose_exec() {
    # -T avoids pseudo-TTY allocation issues in non-interactive CI runners.
    compose exec -T "$@"
}

# Retry configuration: allow overriding via env vars (e.g. WAIT_RETRIES=60)
WAIT_RETRIES=${WAIT_RETRIES:-120}
WAIT_SLEEP=${WAIT_SLEEP:-2}

# Activate virtualenv if available
if [ -f ".venv/bin/activate" ]; then
    source .venv/bin/activate
fi

# Function to check database readiness
# When building from scratch, docker compose may not have enough time to assemble everything within the given timeout
wait_for_database_init() {
    local container=$1
    local user=$2
    local password=$3
    local database=$4
    local table=$5

    echo "🕒 Waiting for table $table initialization in $container..."
    for i in {1..120}; do
        if compose_exec $container mariadb -u $user -p$password $database -e "SELECT 1 FROM $table LIMIT 1;" 2>/dev/null; then
            echo "✅ Table $table is ready in $container"
            return 0
        fi
        echo "⏳ Waiting for table $table... ($i/120)"
        sleep 5
    done
    echo "❌ Timeout waiting for table $table in $container"
    return 1
}

# Function to check MariaDB logs
check_mariadb_logs() {
    local container=$1
    echo "📋 Logs for $container:"
    compose logs $container | tail -20
}

# Function to check existing tables
check_database_tables() {
    local container=$1
    local user=$2
    local password=$3
    local database=$4

    echo "📊 Tables in $database ($container):"
    # Check if it's a PostgreSQL container
    if [[ "$container" == *"postgres"* ]]; then
        compose_exec $container psql -U $user -d $database -c "\dt" 2>/dev/null || echo "❌ Failed to connect to PostgreSQL"
    # Check if it's a ClickHouse container
    elif [[ "$container" == *"clickhouse"* ]]; then
        compose_exec $container clickhouse-client --user $user --password $password --database $database --query "SHOW TABLES" 2>/dev/null || echo "❌ Failed to connect to ClickHouse"
    else
        compose_exec $container mariadb -u $user -p$password $database -e "SHOW TABLES;" 2>/dev/null || echo "❌ Failed to connect to database"
    fi
}

# Function to check ClickHouse table readiness
wait_for_ch_table() {
    local container=$1
    local user=$2
    local password=$3
    local database=$4
    local table=$5

    echo "🕒 Waiting for table $table initialization in $container..."
    for i in {1..120}; do
        if compose_exec $container clickhouse-client --user $user --password $password --database $database --query "SELECT 1 FROM $table LIMIT 1" 2>/dev/null; then
            echo "✅ Table $table is ready in $container"
            return 0
        fi
        echo "⏳ Waiting for table $table... ($i/120)"
        sleep 5
    done
    echo "❌ Timeout waiting for table $table in $container"
    return 1
}

# Function to check PostgreSQL table readiness
wait_for_pg_table() {
    local container=$1
    local user=$2
    local database=$3
    local table=$4

    echo "🕒 Waiting for table $table initialization in $container..."
    for i in {1..120}; do
        if compose_exec $container psql -U $user -d $database -c "SELECT 1 FROM $table LIMIT 1;" 2>/dev/null; then
            echo "✅ Table $table is ready in $container"
            return 0
        fi
        echo "⏳ Waiting for table $table... ($i/120)"
        sleep 5
    done
    echo "❌ Timeout waiting for table $table in $container"
    return 1
}

# Create log directory
mkdir -p logs
echo ""
echo "=== Step 1: Cleaning up previous state ==="
echo ""
compose down --volumes --remove-orphans 2>/dev/null || true

# Only needed when this script builds test-otterstax itself (no IMAGE_TAG).
if [ -z "${IMAGE_TAG}" ]; then
    # otterbrix builds from source inside the image (~1.5-2 GB per job):
    # with no -j, cap the jobs to Docker's RAM like run_benchmark.sh
    # does (CLAUDE.md "Build resources") instead of nproc.
    if [ "$BUILD_JOBS" = "0" ]; then
        _docker_mem_mb=$(docker info --format '{{.MemTotal}}' 2>/dev/null \
                         | awk '{printf "%d", $1/1048576}')
        _docker_cpus=$(docker info --format '{{.NCPU}}' 2>/dev/null || echo 1)
        _mem_jobs=$(( ${_docker_mem_mb:-2048} / 1536 ))
        [ "$_mem_jobs" -lt 1 ] && _mem_jobs=1
        BUILD_JOBS=$(( _docker_cpus < _mem_jobs ? _docker_cpus : _mem_jobs ))
        export BUILD_JOBS
        echo "ℹ️  Auto build jobs: ${BUILD_JOBS} (Docker: ${_docker_cpus} CPUs, ${_docker_mem_mb:-?} MB RAM)"
    fi
fi

# Rebuild Docker images to pick up latest script changes
echo "🔨 Rebuilding Docker images..."
export DOCKER_BUILDKIT=1

if $ENABLE_TRACY; then
    export WITH_TRACY=true
fi

# ENABLE_ASAN=ON in the environment builds test-otterstax as the ASAN image:
# compose.test.yml passes ENABLE_ASAN and ASAN_DEPS to Dockerfile.test, and an
# ASAN build over the prebuilt gRPC / abseil / protobuf / re2 / otterbrix
# packages is not sound (their headers change layouts under ASAN —
# asan-deps.profile), so ASAN_DEPS=true always goes with it. The CI path
# (IMAGE_TAG) builds its image itself with both build-args.
if [ "${ENABLE_ASAN:-OFF}" = "ON" ]; then
    export ENABLE_ASAN ASAN_DEPS=true
fi
# TSAN_DEPS=true rebuilds the atomics-using packages (otterbrix, actor-zeta, librdkafka, gRPC, abseil,
# protobuf, re2) with -fsanitize=thread; like ASAN_DEPS it always goes with its variant.
if [ "${ENABLE_TSAN:-OFF}" = "ON" ]; then
    export ENABLE_TSAN TSAN_DEPS=true
fi

# CI path: the Spark client matrix image (Dockerfile.spark-test) is pre-built
# by the workflow and its tag passed in SPARK_CLIENT_IMAGE.
SPARK_CLIENT_BUILD="test-spark-client"
if [ -n "${SPARK_CLIENT_IMAGE}" ]; then
    echo "ℹ️  SPARK_CLIENT_IMAGE=${SPARK_CLIENT_IMAGE} set; skipping test-spark-client build"
    SPARK_CLIENT_BUILD=""
fi

# A sanitizer run needs its own instrumented dependency image: a caller's DEPS_IMAGE that is not of that
# variant would silently build the test image over uninstrumented dependencies.
if [ "${ENABLE_ASAN:-OFF}" = "ON" ] && [ -n "${DEPS_IMAGE:-}" ] && [[ "${DEPS_IMAGE}" != *-asan* ]]; then
    echo "❌ ENABLE_ASAN=ON but DEPS_IMAGE=${DEPS_IMAGE} is not an ASAN dependency image (-asan)" >&2
    exit 1
fi
if [ "${ENABLE_TSAN:-OFF}" = "ON" ] && [ -n "${DEPS_IMAGE:-}" ] && [[ "${DEPS_IMAGE}" != *-tsan* ]]; then
    echo "❌ ENABLE_TSAN=ON but DEPS_IMAGE=${DEPS_IMAGE} is not a TSAN dependency image (-tsan)" >&2
    exit 1
fi

if [ -n "${IMAGE_TAG}" ]; then
    # CI / sanitizer path: test-otterstax image is pre-built with specific
    # build-args (e.g. ENABLE_ASAN / ENABLE_TSAN) by the workflow
    echo "ℹ️  IMAGE_TAG=${IMAGE_TAG} set; skipping test-otterstax build"
    compose build test-client rustfs-init $SPARK_CLIENT_BUILD
else
    # Dockerfile.test starts FROM the dependency image of its variant: pulled,
    # or built here once when the registry has none for this platform.
    _deps_variant=release
    [ "${ENABLE_ASAN:-OFF}" = "ON" ] && _deps_variant=asan
    [ "${ENABLE_TSAN:-OFF}" = "ON" ] && _deps_variant=tsan
    # A caller's DEPS_IMAGE wins (an experimental deps image, e.g. a local otterbrix package baked in).
    DEPS_IMAGE="${DEPS_IMAGE:-$("$SCRIPT_DIR/scripts/deps-image.sh" "$_deps_variant")}"
    export DEPS_IMAGE
    echo "ℹ️  Dependency image: ${DEPS_IMAGE}"
    compose build test-client test-otterstax rustfs-init $SPARK_CLIENT_BUILD
fi

echo "✅ Previous containers and volumes removed"

echo ""
echo "=== Step 2: Starting databases ==="
echo ""
compose up -d mariadb1 mariadb2 postgres1 clickhouse1 kafka

# RustFS for the s3 external-table tests; rustfs-init seeds test-bucket then exits.
echo "🪣 Starting RustFS + seeding test-bucket..."
compose up -d rustfs rustfs-init

echo ""
echo "=== Step 3: Waiting for databases to be ready ==="
echo ""

# Wait for MariaDB1 to be ready (use mariadb client to verify SQL connectivity)
echo "🕒 Waiting for MariaDB1 to be ready..."
for ((i=1;i<=WAIT_RETRIES;i++)); do
    if compose_exec mariadb1 sh -c "(command -v mysqladmin >/dev/null 2>&1 && mysqladmin -h 127.0.0.1 -u user1 -ppassword1 ping >/dev/null 2>&1) || mariadb -h 127.0.0.1 -u user1 -ppassword1 -e 'SELECT 1;'" >/dev/null 2>&1; then
        echo "✅ MariaDB1 is ready"
        break
    fi
    echo "⏳ Waiting for MariaDB1... ($i/${WAIT_RETRIES})"
    sleep ${WAIT_SLEEP}
    if [ $i -eq ${WAIT_RETRIES} ]; then
        echo "❌ Timeout waiting for MariaDB1"
        compose logs mariadb1 | tail -20
        exit 1
    fi
done

# Wait for MariaDB2 to be ready (use mariadb client to verify SQL connectivity)
echo "🕒 Waiting for MariaDB2 to be ready..."
for ((i=1;i<=WAIT_RETRIES;i++)); do
    if compose_exec mariadb2 sh -c "(command -v mysqladmin >/dev/null 2>&1 && mysqladmin -h 127.0.0.1 -u user2 -ppassword2 ping >/dev/null 2>&1) || mariadb -h 127.0.0.1 -u user2 -ppassword2 -e 'SELECT 1;'" >/dev/null 2>&1; then
        echo "✅ MariaDB2 is ready"
        break
    fi
    echo "⏳ Waiting for MariaDB2... ($i/${WAIT_RETRIES})"
    sleep ${WAIT_SLEEP}
    if [ $i -eq ${WAIT_RETRIES} ]; then
        echo "❌ Timeout waiting for MariaDB2"
        compose logs mariadb2 | tail -20
        exit 1
    fi
done

# Wait for PostgreSQL to be ready
echo "🕒 Waiting for PostgreSQL to be ready..."
for ((i=1;i<=WAIT_RETRIES;i++)); do
    if compose_exec postgres1 pg_isready -U pguser -d pgdb >/dev/null 2>&1; then
        echo "✅ PostgreSQL is ready"
        break
    fi
    echo "⏳ Waiting for PostgreSQL... ($i/${WAIT_RETRIES})"
    sleep ${WAIT_SLEEP}
    if [ $i -eq ${WAIT_RETRIES} ]; then
        echo "❌ Timeout waiting for PostgreSQL"
        compose logs postgres1 | tail -20
        exit 1
    fi
done

# Wait for ClickHouse to be ready
echo "🕒 Waiting for ClickHouse to be ready..."
for i in {1..30}; do
    if compose_exec clickhouse1 clickhouse-client --user chuser --password chpassword --query "SELECT 1" >/dev/null 2>&1; then
        echo "✅ ClickHouse is ready"
        break
    fi
    echo "⏳ Waiting for ClickHouse... ($i/30)"
    sleep 2
    if [ $i -eq 30 ]; then
        echo "❌ Timeout waiting for ClickHouse"
        compose logs clickhouse1 | tail -20
        exit 1
    fi
done

# Give databases extra time to be fully ready
echo "⏳ Giving databases extra time to stabilize..."
sleep 5

echo ""
echo "=== Step 4: Creating test data ==="
echo ""
# Create test data by connecting directly to running databases
# Use --use-aliases to ensure proper network connectivity
compose run --rm --no-deps --use-aliases test-client python create_test_data.py

if [ $? -ne 0 ]; then
    echo "❌ Test data creation failed!"
    echo "📋 Checking database status..."
    compose_exec mariadb1 mariadb -u user1 -ppassword1 db1 -e "SELECT 1;" 2>&1 || echo "MariaDB1 not accessible"
    compose_exec mariadb2 mariadb -u user2 -ppassword2 db2 -e "SELECT 1;" 2>&1 || echo "MariaDB2 not accessible"
    compose_exec postgres1 psql -U pguser -d pgdb -c "SELECT 1;" 2>&1 || echo "PostgreSQL not accessible"
    compose_exec clickhouse1 clickhouse-client --user chuser --password chpassword --database chdb --query "SELECT 1" 2>&1 || echo "ClickHouse not accessible"
    exit 1
fi

echo ""
echo "=== Step 5: Verifying data creation ==="
echo ""
# Check that tables were created
check_database_tables mariadb1 user1 password1 db1
check_database_tables mariadb2 user2 password2 db2
check_database_tables postgres1 pguser "" pgdb
check_database_tables clickhouse1 chuser chpassword chdb

echo ""
echo "=== Step 6: Checking specific tables ==="
echo ""
wait_for_database_init mariadb1 user1 password1 db1 campaigns
wait_for_database_init mariadb2 user2 password2 db2 impressions
wait_for_pg_table postgres1 pguser pgdb products
wait_for_ch_table clickhouse1 chuser chpassword chdb orders

# Wait for the one-shot rustfs-init to finish seeding test-bucket so the s3
# external-table tests find their fixtures. It exits after seeding; a failed
# exit is reported with its logs and the run goes on — the s3 tests answer the
# missing objects on their own.
echo "🕒 Waiting for RustFS bucket seeding to complete..."
for i in {1..60}; do
    status=$(docker inspect test-rustfs-init --format '{{.State.Status}}' 2>/dev/null || echo "missing")
    if [ "$status" = "exited" ]; then
        code=$(docker inspect test-rustfs-init --format '{{.State.ExitCode}}' 2>/dev/null || echo "?")
        if [ "$code" = "0" ]; then
            echo "✅ RustFS test-bucket seeded"
        else
            echo "❌ rustfs-init exited with code $code — test-bucket is not seeded, the s3 tests will fail"
            compose logs rustfs-init 2>/dev/null || true
        fi
        break
    fi
    sleep 2
    if [ $i -eq 60 ]; then
        echo "⚠️  rustfs-init did not finish in time; s3 tests may retry"
        compose logs rustfs-init 2>/dev/null || true
    fi
done

echo ""
echo "=== Step 7: Starting otterstax ==="
echo ""
compose up -d test-otterstax

# Wait for otterstax to be healthy with retry logic. There is no HTTP management
# port anymore — probe the FlightSQL wire port (8815) instead. Connections are
# registered from the baked-in connection config at startup.
echo "🕒 Waiting for otterstax to be healthy..."
for ((i=1;i<=WAIT_RETRIES;i++)); do
    if compose_exec test-otterstax bash -c 'timeout 2 bash -c "</dev/tcp/localhost/8815"' >/dev/null 2>&1; then
        echo "✅ Otterstax is healthy"
        break
    fi
    echo "⏳ Waiting for otterstax... ($i/${WAIT_RETRIES})"
    sleep ${WAIT_SLEEP}
    if [ $i -eq ${WAIT_RETRIES} ]; then
        echo "❌ Timeout waiting for otterstax"
        compose logs test-otterstax | tail -30
        exit 1
    fi
done

# Give otterstax extra time to fully initialize all backends
echo "⏳ Giving otterstax extra time to initialize backends..."
sleep 10

if $ENABLE_TRACY && ! $TRACY_SEP; then
    echo ""
    echo "=== Step 7b: Starting Tracy capture ==="
    echo ""
    echo "📋 Tracy port check (bash /dev/tcp inside container):"
    compose_exec test-otterstax bash -c "
        timeout 2 bash -c '</dev/tcp/localhost/8086' 2>/dev/null \
            && echo 'Port 8086 OPEN — Tracy IS listening' \
            || echo 'Port 8086 CLOSED — Tracy is NOT listening'
        timeout 2 bash -c '</dev/tcp/localhost/8815' 2>/dev/null \
            && echo 'Port 8815 OPEN (FlightSQL wire sanity check OK)' \
            || echo 'Port 8815 CLOSED (FlightSQL wire — unexpected)'
    " 2>/dev/null || echo "(exec failed)"
    echo "📋 Tracy port check (nc from host via exposed port):"
    nc -z -w 2 localhost 8086 2>/dev/null && echo "Port 8086 reachable from host" || echo "Port 8086 NOT reachable from host"
    echo "📋 otterstax server stdout (last 20 lines):"
    compose logs --no-color --tail 20 test-otterstax 2>/dev/null || true
    echo ""
    # Run tracy-capture as a sidecar container (the binary lives in the image, not on the macOS host).
    # It connects to test-otterstax via the Docker network and writes to the mounted profiles dir.
    TRACY_CAPTURE_CONTAINER="tracy-capture-${COMPOSE_PROJECT_NAME}-$$"
    docker run -d \
        --name "$TRACY_CAPTURE_CONTAINER" \
        --network "${COMPOSE_PROJECT_NAME}_test_app_network" \
        -v "$TRACY_OUTPUT_DIR:/tracy_profiles" \
        "otterstax_app:${IMAGE_TAG:-latest}" \
        tracy-capture -a test-otterstax -p 8086 -o /tracy_profiles/otterstax.tracy -f
    sleep 2
    if docker inspect "$TRACY_CAPTURE_CONTAINER" --format '{{.State.Running}}' 2>/dev/null | grep -q true; then
        echo "✅ Tracy capture running in container $TRACY_CAPTURE_CONTAINER"
    else
        echo "⚠️  tracy-capture container exited immediately"
        docker logs "$TRACY_CAPTURE_CONTAINER" 2>/dev/null | tail -10
        docker rm "$TRACY_CAPTURE_CONTAINER" 2>/dev/null || true
        TRACY_CAPTURE_CONTAINER=""
    fi
fi

echo ""
echo "=== Step 8: Running main tests ==="
echo ""

TEST_RC=0

if $TRACY_SEP; then
    # Per-test Tracy capture: each test gets its own tracy-capture sidecar.
    # otterstax is restarted between tests so tracy-capture receives a clean TCP
    # disconnect and can finalise its .tracy file before the next test begins.
    # The same files, in the same order, as the standard mode's
    # tests/scripts/startup.sh — keep the two lists in step.
    TESTS=(
        "FlightSQL Schema (MySQL backend):test_schema_flightsql_client_mysql_backend.py"
        "FlightSQL Schema (PostgreSQL backend):test_schema_flightsql_client_pg_backend.py"
        "FlightSQL Schema (ClickHouse backend):test_schema_flightsql_client_ch_backend.py"
        "Cross-backend Schema:test_schema_cross_backend.py"
        "Cross-backend JOIN Schema:test_schema_cross_backend_join.py"
        "FlightSQL Client (MySQL backend):test_flightsql_client_mysql_backend.py"
        "FlightSQL Client (PostgreSQL backend):test_flightsql_client_pg_backend.py"
        "FlightSQL Client (ClickHouse backend):test_flightsql_client_ch_backend.py"
        "MySQL Client (MySQL backend):test_mysql_client_mysql_backend.py"
        "PostgreSQL Client (MySQL backend):test_pg_client_mysql_backend.py"
        "MySQL Client (PostgreSQL backend):test_mysql_client_pg_backend.py"
        "PostgreSQL Client (PostgreSQL backend):test_pg_client_pg_backend.py"
        "MySQL Client (ClickHouse backend):test_mysql_client_ch_backend.py"
        "PostgreSQL Client (ClickHouse backend):test_pg_client_ch_backend.py"
        "FlightSQL Client (MySQL backend, mutable):test_flightsql_client_mysql_backend_mutable.py"
        "PostgreSQL Client (otterbrix-local DML row counts):test_pg_client_otb_local_dml.py"
        "Multi-chunk results (PG, MySQL, FlightSQL wires; COPY ... TO file/s3):test_multichunk_frontends.py"
        "FlightSQL Client (otterbrix-local schema contract):test_flightsql_client_otb_local.py"
        "PostgreSQL extended protocol (raw wire):test_pg_extended_protocol.py"
        "MySQL wire protocol (raw socket):test_mysql_wire_protocol.py"
        "Transactions (PostgreSQL wire):test_transactions_pg_wire.py"
        "Transactions (MySQL wire):test_transactions_mysql_wire.py"
        "FlightSQL Client (GetTables, BEGIN refused):test_flightsql_client_tables_and_transactions.py"
        "Remote DML (pushed whole or refused, backend transactions):test_remote_row_dml.py"
        "Pushed JOINs (ClickHouse Bool, shared names, DISTINCT ON):test_pushed_joins.py"
        "Pushed CASE (filtered metrics):test_pushed_case.py"
        "Cross-backend Queries (MySQL wire):test_cross_backend_queries_mysql.py"
        "Cross-backend Queries (PostgreSQL wire):test_cross_backend_queries_pg.py"
        "Concurrency:test_concurrency.py"
        "Stress (optional):test_stress.py"
        "Schema MySQL Client (file external, all formats):test_schema_mysql_file.py"
        "Schema MySQL Client (s3 external, all formats):test_schema_mysql_s3.py"
        "MySQL Client (file external, all formats):test_mysql_file.py"
        "MySQL Client (file external, ndjson):test_mysql_file_ndjson.py"
        "MySQL Client (s3 external, all formats):test_mysql_s3.py"
        "MySQL Client (s3 streaming, format option + aborted upload):test_mysql_s3_stream.py"
        "MySQL Client (JOIN sql-backend ⋈ s3 parquet → s3 csv):test_mysql_join_sql_s3_to_s3.py"
        "MySQL Client (JOIN otterbrix-local ⋈ s3 parquet):test_mysql_join_otb_local_s3.py"
        "MySQL Client (JOIN sql backend ⋈ otterbrix-local, string key):test_mysql_join_otb_local_backend.py"
        "MySQL Client (JOIN s3 parquet ⋈ file csv ⋈ otterbrix-local):test_mysql_join_otb_local_s3_file.py"
        "Kafka SOURCE Ingestion (PostgreSQL wire):test_kafka_source_ingestion.py"
        "Kafka SOURCE Exactly-Once (PostgreSQL wire):test_kafka_exactly_once_source.py"
        "Kafka INSERT-Produce (PostgreSQL wire):test_kafka_insert_produce.py"
        "Kafka Continuous STREAM (PostgreSQL wire):test_kafka_stream.py"
        "Kafka STREAM Exactly-Once (PostgreSQL wire):test_kafka_exactly_once.py"
        "Kafka STREAM Write / INSERT VALUES (PostgreSQL wire):test_kafka_stream_write.py"
        "Semantic-layer connect (PostgreSQL wire):test_semantic_layer_connect.py"
        "information_schema (both wires):test_information_schema.py"
        "dbt SQL shapes (pinned):test_dbt_sql_shapes.py"
        "Metabase catalog replay:test_metabase_replay.py"
    )

    SEP_PASSED=0
    SEP_FAILED=0

    for entry in "${TESTS[@]}"; do
        test_name="${entry%%:*}"
        test_file="${entry#*:}"
        tracy_out="${test_file%.py}.tracy"

        echo ""
        echo "========================================="
        echo " [Tracy-Sep] $test_name"
        echo "========================================="

        # (Re)start otterstax fresh for this test.
        compose up -d test-otterstax
        echo "⏳ Waiting for otterstax to be healthy..."
        _skip=false
        for ((i=1;i<=WAIT_RETRIES;i++)); do
            if compose_exec test-otterstax bash -c 'timeout 2 bash -c "</dev/tcp/localhost/8815"' >/dev/null 2>&1; then
                echo "✅ Otterstax healthy"
                break
            fi
            sleep ${WAIT_SLEEP}
            if [ $i -eq ${WAIT_RETRIES} ]; then
                echo "❌ Timeout waiting for otterstax — skipping $test_name"
                compose stop test-otterstax 2>/dev/null || true
                compose rm -f test-otterstax 2>/dev/null || true
                SEP_FAILED=$((SEP_FAILED + 1))
                _skip=true
                break
            fi
        done
        if $_skip; then continue; fi

        # Connections are baked into the otterstax image (tests/scripts/config.yaml)
        # and registered from that file at startup — nothing to add here. The
        # fresh restart above re-registers them automatically.

        # Start a dedicated tracy-capture sidecar for this test.
        SEP_CAPTURE="tracy-sep-${COMPOSE_PROJECT_NAME}-$$-$((SEP_PASSED + SEP_FAILED))"
        docker run -d \
            --name "$SEP_CAPTURE" \
            --network "${COMPOSE_PROJECT_NAME}_test_app_network" \
            -v "$TRACY_OUTPUT_DIR:/tracy_profiles" \
            "otterstax_app:${IMAGE_TAG:-latest}" \
            tracy-capture -a test-otterstax -p 8086 -o "/tracy_profiles/${tracy_out}" -f
        sleep 2
        if ! docker inspect "$SEP_CAPTURE" --format '{{.State.Running}}' 2>/dev/null | grep -q true; then
            echo "⚠️  tracy-capture failed to start for $test_name"
            docker rm "$SEP_CAPTURE" 2>/dev/null || true
            SEP_CAPTURE=""
        fi

        # Run the individual test.
        compose run --rm --use-aliases test-client bash -c "cd /app && python $test_file"
        _test_rc=$?

        if [ $_test_rc -eq 0 ]; then
            echo "✅ PASSED: $test_name"
            SEP_PASSED=$((SEP_PASSED + 1))
        else
            echo "❌ FAILED: $test_name (exit code $_test_rc)"
            SEP_FAILED=$((SEP_FAILED + 1))
        fi

        # Stop otterstax so tracy-capture receives a clean TCP disconnect and
        # can finalise the output file before we move to the next test.
        compose stop test-otterstax 2>/dev/null || true

        if [ -n "$SEP_CAPTURE" ]; then
            echo "⏳ Waiting for tracy-capture to finalise ${tracy_out}..."
            for i in {1..30}; do
                if ! docker inspect "$SEP_CAPTURE" --format '{{.State.Running}}' 2>/dev/null | grep -q true; then
                    echo "✅ Tracy capture done (${i}s)"
                    break
                fi
                sleep 1
                if [ $i -eq 30 ]; then
                    echo "⚠️  tracy-capture did not exit within 30s — stopping"
                    docker stop "$SEP_CAPTURE" 2>/dev/null || true
                fi
            done
            docker logs "$SEP_CAPTURE" 2>&1 | tail -5
            docker rm "$SEP_CAPTURE" 2>/dev/null || true
            SEP_CAPTURE=""
            if [ -f "$TRACY_OUTPUT_DIR/${tracy_out}" ]; then
                echo "📊 Saved: $TRACY_OUTPUT_DIR/${tracy_out}"
            else
                echo "⚠️  Tracy file not found: $TRACY_OUTPUT_DIR/${tracy_out}"
            fi
        fi

        # Remove the stopped container so compose up recreates it fresh next iteration.
        compose rm -f test-otterstax 2>/dev/null || true
    done

    echo ""
    echo "=== Tracy-Sep Test Summary: $SEP_PASSED passed, $SEP_FAILED failed ==="
    [ $SEP_FAILED -gt 0 ] && TEST_RC=1 || TEST_RC=0
else
    # Standard mode: run all tests in a single container via the startup script.
    # `set -e` is active: a non-zero exit here would abort the script on this
    # very line — before `TEST_RC=$?` could read it, before Step 8c below and
    # before the Step 9 cleanup, leaving the whole stack up. Capture the rc via
    # `|| TEST_RC=$?` (the shape Step 8c and the Tracy branch already use) so a
    # failed test is handled, not fatal.
    TEST_RC=0
    compose run --rm --use-aliases test-client bash -c "/app/startup.sh" || TEST_RC=$?
fi

echo ""
echo "=== Step 8a: FlightSQL e2e against the original drivers ==="
echo ""

# pyarrow / ADBC / the Go database/sql driver against the custom Flight SQL
# frontend — the wire contract the original Apache clients see. The suite
# seeds and drops its own database over the wire.
_flightsql_e2e_rc=0
compose run --rm --use-aliases test-client bash -c "cd /app && python -m pytest flightsql_e2e -v" || _flightsql_e2e_rc=$?
if [ $_flightsql_e2e_rc -eq 0 ]; then
    echo "✅ PASSED: FlightSQL e2e (original drivers)"
else
    echo "❌ FAILED: FlightSQL e2e (exit code $_flightsql_e2e_rc)"
    echo "--- otterstax logs (last 20 lines) ---"
    compose logs test-otterstax 2>/dev/null | tail -20
    TEST_RC=1
fi

if ! $ENABLE_TRACY && [ "${ENABLE_ASAN:-OFF}" != "ON" ] && [ "${ENABLE_TSAN:-OFF}" != "ON" ]; then
    echo ""
    echo "=== Step 8c: Kafka crash-recovery (exactly-once through kill -9) ==="
    echo ""

    echo "♻️  Recreating test-otterstax for a clean data dir..."
    # Capture setup and test failures so Step 9 still cleans up under set -e.
    _crash_rc=0
    compose rm -sf test-otterstax >/dev/null || _crash_rc=$?
    if [ "$_crash_rc" -eq 0 ]; then
        compose up -d test-otterstax || _crash_rc=$?
    fi

    if [ "$_crash_rc" -eq 0 ]; then
        echo "🕒 Waiting for otterstax to be healthy..."
        _crash_ready=false
        for ((i=1;i<=WAIT_RETRIES;i++)); do
            if compose_exec test-otterstax bash -c 'exec 3<>/dev/tcp/localhost/8815' >/dev/null 2>&1; then
                echo "✅ Otterstax is healthy"
                _crash_ready=true
                break
            fi
            sleep ${WAIT_SLEEP}
        done

        if $_crash_ready; then
            compose run --rm --use-aliases \
                -v /var/run/docker.sock:/var/run/docker.sock \
                test-client python test_kafka_crash_recovery.py --docker-container test_otterstax_app \
                || _crash_rc=$?
        else
            echo "❌ otterstax not healthy before crash test"
            _crash_rc=1
        fi
    else
        echo "❌ Could not recreate test-otterstax for the crash test"
    fi

    if [ "$_crash_rc" -eq 0 ]; then
        echo "✅ PASSED: Kafka crash-recovery"
    else
        echo "❌ FAILED: Kafka crash-recovery (exit code $_crash_rc)"
        echo "--- otterstax logs (last 40 lines) ---"
        compose logs --tail 40 test-otterstax || true
        TEST_RC=1
    fi
fi

echo ""
echo "=== Step 8d: Spark Connect client matrix ==="
echo ""
# Every released PySpark client (Dockerfile.spark-test) against the Spark
# Connect frontend, after the standard suite in either mode — `compose run`
# brings test-otterstax back up when the Tracy-Sep loop left it removed.
# `set -e` is active: capture the rc so a failure is reported, not fatal.
_spark_rc=0
compose run --rm --use-aliases test-spark-client /app/run_spark_matrix.sh || _spark_rc=$?
if [ $_spark_rc -eq 0 ]; then
    echo "✅ PASSED: Spark Connect client matrix"
else
    echo "❌ FAILED: Spark Connect client matrix (exit code $_spark_rc)"
    echo "--- otterstax logs (last 40 lines) ---"
    compose logs test-otterstax 2>/dev/null | tail -40
    TEST_RC=1
fi

echo ""
echo "=== Test run exit code: $TEST_RC ==="
if [ $TEST_RC -ne 0 ]; then
    echo "⚠️  Some tests failed. The CI run will continue (exit code preserved in logs)."
else
    echo "✅ All tests passed inside the container."
fi

if $ENABLE_TRACY && [ -n "$TRACY_CAPTURE_CONTAINER" ]; then
    echo ""
    echo "=== Step 8b: Stopping Tracy capture ==="
    echo ""
    # Stop otterstax FIRST — this closes the TCP connection to tracy-capture,
    # which is its natural signal to finalize and write the profile file.
    # Killing tracy-capture directly (SIGTERM) causes it to exit without flushing.
    echo "⏳ Stopping otterstax so tracy-capture receives a clean disconnect..."
    compose stop test-otterstax 2>/dev/null || true

    # Wait up to 30 s for tracy-capture to exit naturally after the disconnect.
    echo "⏳ Waiting for tracy-capture to finalize the profile..."
    for i in {1..30}; do
        if ! docker inspect "$TRACY_CAPTURE_CONTAINER" --format '{{.State.Running}}' 2>/dev/null | grep -q true; then
            echo "✅ Tracy capture finished (${i}s)"
            break
        fi
        sleep 1
        if [ $i -eq 30 ]; then
            echo "⚠️  tracy-capture did not exit within 30s — stopping it now"
            docker stop "$TRACY_CAPTURE_CONTAINER" 2>/dev/null || true
        fi
    done

    echo "📋 Tracy capture log:"
    docker logs "$TRACY_CAPTURE_CONTAINER" 2>&1 | tail -20
    docker rm "$TRACY_CAPTURE_CONTAINER" 2>/dev/null || true
    TRACY_CAPTURE_CONTAINER=""

    if [ -f "$TRACY_FILE" ]; then
        echo "📊 Tracy capture saved: $TRACY_FILE"
        echo "   Open with: tracy-profiler $TRACY_FILE"
    else
        echo "⚠️  Expected Tracy file not found: $TRACY_FILE"
    fi
fi

echo ""
echo "=== Step 9: Cleanup ==="
echo ""
compose down --volumes --remove-orphans

echo "✅ Tests completed."

# Report the suite's verdict to the caller. Until the `|| TEST_RC=$?` above, a
# failed test aborted the script here via `set -e`, so CI saw a non-zero exit by
# accident; now that the failure is captured rather than fatal, the exit status
# has to be set explicitly, or a red suite would be reported green.
exit $TEST_RC
