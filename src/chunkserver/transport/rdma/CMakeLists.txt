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
