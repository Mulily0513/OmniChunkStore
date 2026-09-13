# Copyright (c) 2026 OmniStorage contributors.
# omnistore is licensed under Mulan PSL v2.

compile_library(
  NAME monitor_client
  SRCS
    ../transport/generated/monitor.pb.cc
    ../transport/generated/monitor.grpc.pb.cc
    log_components.cc
    client.cc
  DEPS
    spdk::spdk
    protobuf
    grpcpp
)

add_dependencies(omnistore_monitor_client omnistore_protocol_cpp)
