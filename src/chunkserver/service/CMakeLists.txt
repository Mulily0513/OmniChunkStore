# Copyright (c) 2026 OmniStorage contributors.
# omnistore is licensed under Mulan PSL v2.

compile_library(
  NAME monitor_client
  SRCS
    ${OMNISTORE_CPP_PROTOCOL_DIR}/monitor.pb.cc
    ${OMNISTORE_CPP_PROTOCOL_DIR}/monitor.grpc.pb.cc
    monitor_client.cc
  DEPS
    runtime
    spdk::spdk
    protobuf
    grpcpp
)

add_dependencies(omnistore_monitor_client omnistore_protocol_cpp)

compile_library(
  NAME service
  SRCS controlplane.cc osd_service.cc
  DEPS monitor_client pg transport omnistore_chunkserver_observability
)
