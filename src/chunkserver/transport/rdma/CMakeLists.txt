find_package(mlx5 REQUIRED)

compile_library(
  NAME rdma
  SRCS log_components.cc write_ring.cc
  DEPS
    runtime
    mlx5
    protobuf
    ibverbs
    rdmacm
    anl
    omnistore_chunkserver_observability
)

add_library(omnistore_rdma_native SHARED EXCLUDE_FROM_ALL native_client.cc)
target_include_directories(omnistore_rdma_native PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(omnistore_rdma_native PRIVATE rdma chunkserver_protocol omnistore_internal_osd pthread)
add_dependencies(omnistore_rdma_native omnistore_protocol)
