find_package(mlx5 REQUIRED)

compile_library(
  NAME node_msg
  SRCS
    generated/node_msg.pb.cc
  DEPS
    protobuf
)
add_dependencies(omnistore_node_msg omnistore_protocol_cpp)

compile_library(
  NAME transport
  SRCS
    rdma/log_components.cc
  DEPS
    mlx5
    spdk::spdk
    protobuf
    ibverbs
    rdmacm
)
add_dependencies(omnistore_transport omnistore_protocol_cpp)

compile_library(
  NAME raft_msg
  SRCS
    generated/raft_msg.pb.cc
  DEPS
    protobuf
    node_msg
)
add_dependencies(omnistore_raft_msg omnistore_protocol_cpp)

compile_library(
  NAME chunkserver_protocol
  SRCS
    generated/chunkserver.pb.cc
  DEPS
    protobuf
)
add_dependencies(omnistore_chunkserver_protocol omnistore_protocol_cpp)

compile_library(
  NAME internal_osd
  SRCS
    generated/internal_osd.pb.cc
  DEPS
    protobuf
    node_msg
    chunkserver_protocol
)
add_dependencies(omnistore_internal_osd omnistore_protocol_cpp)
