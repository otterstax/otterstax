set(BACKENDS_COMMON_HEADERS
    backend_actor.hpp
    backend_pool.hpp
    backend_session.hpp
    cast_fallback.hpp
    converter_utils.hpp
    explain_support.hpp
    remote_names.hpp
    scan_sql.hpp
    scheduled_session_base.hpp
    stream_window.hpp
)

set(BACKENDS_COMMON_SOURCES
    backend_actor.cpp
    backend_pool.cpp
    cast_fallback.cpp
    explain_support.cpp
    remote_names.cpp
    scan_sql.cpp
    scheduled_session_base.cpp
)

add_library(backends_common
    ${BACKENDS_COMMON_HEADERS}
    ${BACKENDS_COMMON_SOURCES}
)

target_link_libraries(backends_common PUBLIC
    otterbrix_local
    otterbrix::otterbrix
    actor-zeta::actor-zeta
    catalog_discovery
)

if(ENABLE_TRACY)
    target_link_libraries(backends_common PUBLIC Tracy::TracyClient)
endif()

target_include_directories(backends_common PUBLIC
    ${PROJECT_SOURCE_DIR}
)