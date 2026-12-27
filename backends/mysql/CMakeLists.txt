set(BACKENDS_MYSQL_HEADERS
    chunk_converter.hpp
    session.hpp
)

set(BACKENDS_MYSQL_SOURCES
    chunk_converter.cpp
    session.cpp
)

add_library(backends_mysql
    ${BACKENDS_MYSQL_HEADERS}
    ${BACKENDS_MYSQL_SOURCES}
)

target_link_libraries(backends_mysql PUBLIC
    backends_common
    Boost::boost
    connectors
    catalog_discovery
    otterbrix_local
    otterbrix::otterbrix
    actor-zeta::actor-zeta
)

if(ENABLE_TRACY)
    target_link_libraries(backends_mysql PUBLIC Tracy::TracyClient)
endif()

target_include_directories(backends_mysql PUBLIC
    ${PROJECT_SOURCE_DIR}
)
