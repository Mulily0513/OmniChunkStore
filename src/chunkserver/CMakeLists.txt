# Copyright (c) 2023-2024 ChinaUnicom
# omnistore is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

find_package(spdk REQUIRED)
find_package(absl REQUIRED)

add_subdirectory(runtime)
add_subdirectory(runtime/config)
add_subdirectory(runtime/observability)
add_library(omnistore_chunkserver_observability STATIC
  chunkserver_metrics.cc
  pg/mutable/raftgroup/raft_metrics.cc
  transport/transport_metrics.cc
  localstore/core/bdev_metrics.cc)

target_link_libraries(omnistore_chunkserver_observability
  PUBLIC
    runtime
    omnistore_runtime_observability
  PRIVATE
    spdk::spdk
    prometheus-cpp::core)

target_include_directories(omnistore_chunkserver_observability
  PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
include(${PROJECT_SOURCE_DIR}/proto/chunkserver.cmake)
add_subdirectory(transport)
add_subdirectory(localstore)
add_subdirectory(pg)
add_subdirectory(service)
add_subdirectory(tests)

add_library(omnistore_chunkserver_service STATIC
  osd.cc
)

target_link_libraries(omnistore_chunkserver_service
  PRIVATE
    runtime
    chunkserver_config
    service
    spdk::spdk
    chunkserver_protocol
    internal_osd
    pg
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

target_link_libraries(omnistore-chunkserver PRIVATE omnistore_chunkserver_service chunkserver_config localstore numa)

install(TARGETS omnistore-chunkserver DESTINATION bin PERMISSIONS OWNER_EXECUTE OWNER_WRITE OWNER_READ
                    GROUP_EXECUTE GROUP_READ WORLD_READ WORLD_EXECUTE)

target_include_directories (omnistore_chunkserver_service
  PUBLIC
    ${COMMON_INCLUDE_DIRS}
    ${CMAKE_CURRENT_SOURCE_DIR})

target_include_directories(omnistore-chunkserver
  PRIVATE
    ${COMMON_INCLUDE_DIRS})
