set(cluster_schema "${PROJECT_SOURCE_DIR}/src/monitor/config/settings/schema.json")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${cluster_schema}")
file(READ "${cluster_schema}" CLUSTER_CONFIG_SCHEMA)
configure_file(cluster_schema.h.in "${CMAKE_CURRENT_BINARY_DIR}/cluster_schema.h" @ONLY)
compile_library(
  NAME chunkserver_config
  SRCS config.cc
)
target_include_directories(omnistore_chunkserver_config PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
