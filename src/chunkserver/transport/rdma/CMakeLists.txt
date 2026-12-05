find_package(mlx5 REQUIRED)

compile_library(
  NAME rdma
  SRCS log_components.cc
  DEPS
    runtime
    mlx5
    protobuf
    ibverbs
    rdmacm
    omnistore_chunkserver_observability
)
