# The backend module of the process (runtime_t -> backend_manager_t ->
# engine_t, every module owned by main.cpp): backend_manager_t owns backend
# groups (pool + connection actors) and provides startup discovery, s3 alias
# registration, and catalog table registration.
add_subdirectory(common)
add_subdirectory(clickhouse)
add_subdirectory(postgresql)
add_subdirectory(mysql)

set(BACKENDS_HEADERS
    backend_manager.hpp
    connection_retry.hpp
)

set(BACKENDS_SOURCES
    backend_manager.cpp
)

add_library(backends
    ${BACKENDS_HEADERS}
    ${BACKENDS_SOURCES}
)

target_link_libraries(backends PUBLIC
    backends_common
    backends_clickhouse
    backends_postgresql
    backends_mysql
    Boost::boost
    actor-zeta::actor-zeta
    otterbrix::otterbrix
    arrow::arrow
    PostgreSQL::PostgreSQL
    clickhouse-cpp-lib::clickhouse-cpp-lib
    config::config
    runtime
    catalog
    otterstax_federation
    connectors
    integration
    kafka_runtime
    s3
)

target_include_directories(backends PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/..
)
