# Federation metadata and backend reachability helpers.
set(OTTERSTAX_FEDERATION_HEADERS
    reachability.hpp
    metadata.hpp
)

set(OTTERSTAX_FEDERATION_SOURCES
    metadata.cpp
)

add_library(otterstax_federation
    ${OTTERSTAX_FEDERATION_HEADERS}
    ${OTTERSTAX_FEDERATION_SOURCES}
)

target_link_libraries(otterstax_federation PUBLIC
    otterbrix_local
    otterbrix::otterbrix
)

target_include_directories(otterstax_federation PUBLIC
    ${PROJECT_SOURCE_DIR}
)
