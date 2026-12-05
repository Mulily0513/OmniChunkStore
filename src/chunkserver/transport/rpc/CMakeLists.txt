compile_library(
  NAME transport
  SRCS connect_cache.cc
  DEPS
    tcp
    rdma
    runtime
    omnistore_chunkserver_observability
)
