# Copyright (c) 2026 OmniStorage contributors.
# omnistore is licensed under Mulan PSL v2.

compile_library(
  NAME service
  SRCS
    ${OMNISTORE_CPP_PROTOCOL_DIR}/monitor.pb.cc
    ${OMNISTORE_CPP_PROTOCOL_DIR}/monitor.grpc.pb.cc
    controlplane/controlplane.cc controlplane/pg_lifecycle.cc dataplane/dataplane.cc
  DEPS pg transport grpcpp protobuf
)

add_dependencies(omnistore_service omnistore_protocol_cpp)
