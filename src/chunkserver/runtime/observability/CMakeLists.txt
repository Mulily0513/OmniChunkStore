add_library(omnistore_runtime_observability STATIC tracing.cc logging_config.cc prometheus_exporter.cc runtime_metrics.cc io_metrics.cc)
target_link_libraries(omnistore_runtime_observability
  PUBLIC opentelemetry-cpp::api
  PRIVATE runtime
    spdk::spdk
    prometheus-cpp::pull
    prometheus-cpp::core
    opentelemetry-cpp::sdk
    opentelemetry-cpp::otlp_grpc_exporter)
