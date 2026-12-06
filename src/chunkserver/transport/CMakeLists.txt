compile_library(
  NAME node_msg
  SRCS
    ${OMNISTORE_CPP_PROTOCOL_DIR}/node_msg.pb.cc
  DEPS
    protobuf
)
add_dependencies(omnistore_node_msg omnistore_protocol_cpp)

compile_library(
  NAME raft_msg
  SRCS
    ${OMNISTORE_CPP_PROTOCOL_DIR}/raft_msg.pb.cc
  DEPS
    protobuf
    node_msg
)
add_dependencies(omnistore_raft_msg omnistore_protocol_cpp)

compile_library(
  NAME chunkserver_protocol
  SRCS
    ${OMNISTORE_CPP_PROTOCOL_DIR}/chunkserver.pb.cc
  DEPS
    protobuf
)
add_dependencies(omnistore_chunkserver_protocol omnistore_protocol_cpp)

compile_library(
  NAME internal_osd
  SRCS
    ${OMNISTORE_CPP_PROTOCOL_DIR}/internal_osd.pb.cc
  DEPS
    protobuf
    node_msg
    chunkserver_protocol
)
add_dependencies(omnistore_internal_osd omnistore_protocol_cpp)

add_subdirectory(tcp)
add_subdirectory(rdma)
add_subdirectory(rpc)
