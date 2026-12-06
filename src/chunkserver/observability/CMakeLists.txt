add_library(omnistore_chunkserver_observability STATIC metrics.cc tracing.cc data_statistics.cc logging_config.cc)

target_link_libraries(omnistore_chunkserver_observability
  PUBLIC
    runtime
    opentelemetry-cpp::api
  PRIVATE
    spdk::spdk
    prometheus-cpp::pull
    prometheus-cpp::core
    opentelemetry-cpp::sdk
    opentelemetry-cpp::otlp_grpc_exporter)

target_include_directories(omnistore_chunkserver_observability
  PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
