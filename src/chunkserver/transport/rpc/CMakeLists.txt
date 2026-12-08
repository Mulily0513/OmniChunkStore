compile_library(
  NAME transport
  SRCS connect_cache.cc rpc_client.cc server.cc
  DEPS
    tcp
    rdma
    runtime
    chunkserver_config
    omnistore_chunkserver_observability
)
