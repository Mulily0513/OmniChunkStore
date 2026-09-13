
# include_directories(${numa_INCLUDE_DIRS})

add_library(omnistore_chunkserver_service STATIC
  osd.cc
  osd_service.cc
  partition_manager.cc
  osd_stm.cc
  data_statistics.cc
  mon_client.cc
)

# target_link_libraries(omnistore_chunkserver_service ${numa_LIBRARIES})
target_link_libraries(omnistore_chunkserver_service
  PUBLIC
    runtime
    chunkserver_config
    chunkserver_log
    monitor_client
    spdk::spdk
    raft_msg
    chunkserver_protocol
    internal_osd
    raftgroup
    transport
    localstore
    omnistore_chunkserver_observability
)

add_executable(omnistore-chunkserver
  ${PROJECT_SOURCE_DIR}/cmd/chunkserver/main.cc
)
add_dependencies(omnistore-chunkserver omnistore_protocol)

set_target_properties(omnistore-chunkserver PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin"
  OUTPUT_NAME "chunkserver"
)

target_link_libraries(omnistore-chunkserver PRIVATE omnistore_chunkserver_service)

install(TARGETS omnistore-chunkserver DESTINATION bin PERMISSIONS OWNER_EXECUTE OWNER_WRITE OWNER_READ
                    GROUP_EXECUTE GROUP_READ WORLD_READ WORLD_EXECUTE)

target_include_directories (omnistore_chunkserver_service
  PUBLIC
    ${COMMON_INCLUDE_DIRS}
    ${CMAKE_CURRENT_SOURCE_DIR})

target_include_directories(omnistore-chunkserver
  PRIVATE
    ${COMMON_INCLUDE_DIRS})

# GCC 11 emits a false-positive maybe-uninitialized diagnostic for the
# std::optional returned by get_rpc_port() in osd.cc at -O3. Keep -Werror for
# the rest of the target while allowing this compiler-version-specific warning.
if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND
    CMAKE_CXX_COMPILER_VERSION VERSION_LESS 12)
  target_compile_options(omnistore_chunkserver_service PRIVATE -Wno-error=maybe-uninitialized)
endif()
