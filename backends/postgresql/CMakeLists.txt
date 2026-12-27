set(BACKENDS_POSTGRESQL_HEADERS
    chunk_converter.hpp
    session.hpp
)

set(BACKENDS_POSTGRESQL_SOURCES
    chunk_converter.cpp
    session.cpp
)

add_library(backends_postgresql
    ${BACKENDS_POSTGRESQL_HEADERS}
    ${BACKENDS_POSTGRESQL_SOURCES}
)

target_link_libraries(backends_postgresql PUBLIC
    backends_common
    PostgreSQL::PostgreSQL
    connectors
    catalog_discovery
    otterbrix_local
    otterbrix::otterbrix
    actor-zeta::actor-zeta
)

if(ENABLE_TRACY)
    target_link_libraries(backends_postgresql PUBLIC Tracy::TracyClient)
endif()

target_include_directories(backends_postgresql PUBLIC
    ${PROJECT_SOURCE_DIR}
)
