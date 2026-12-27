set(BACKENDS_CLICKHOUSE_HEADERS
    chunk_converter.hpp
    session.hpp
)

set(BACKENDS_CLICKHOUSE_SOURCES
    chunk_converter.cpp
    session.cpp
)

add_library(backends_clickhouse
    ${BACKENDS_CLICKHOUSE_HEADERS}
    ${BACKENDS_CLICKHOUSE_SOURCES}
)

target_link_libraries(backends_clickhouse PUBLIC
    backends_common
    clickhouse-cpp-lib::clickhouse-cpp-lib
    connectors
    catalog_discovery
    otterbrix_local
    otterbrix::otterbrix
    actor-zeta::actor-zeta
)

if(ENABLE_TRACY)
    target_link_libraries(backends_clickhouse PUBLIC Tracy::TracyClient)
endif()

target_include_directories(backends_clickhouse PUBLIC
    ${PROJECT_SOURCE_DIR}
)
