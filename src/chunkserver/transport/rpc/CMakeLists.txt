compile_library(
  NAME transport
  SRCS connect_cache.cc rpc_client.cc server.cc ../transport_metrics.cc
  DEPS
    omnistore_runtime_observability
    prometheus-cpp::core
    tcp
    rdma
    runtime
    chunkserver_config
)
