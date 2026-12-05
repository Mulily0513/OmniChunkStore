# Copyright (c) 2026 OmniStorage contributors.
# omnistore is licensed under Mulan PSL v2.

compile_library(
  NAME monitor_client
  SRCS
    ../../transport/generated/monitor.pb.cc
    ../../transport/generated/monitor.grpc.pb.cc
    log_components.cc
    client.cc
  DEPS
    runtime
    spdk::spdk
    protobuf
    grpcpp
)

add_dependencies(omnistore_monitor_client omnistore_protocol_cpp)

compile_library(
  NAME controlplane
  SRCS mon_client.cc
  DEPS monitor_client pg
)
