include_guard(GLOBAL)

find_program(OMNISTORE_BASH_EXECUTABLE bash REQUIRED)
find_program(OMNISTORE_PROTOC_EXECUTABLE protoc REQUIRED)
find_program(OMNISTORE_GRPC_CPP_PLUGIN_EXECUTABLE grpc_cpp_plugin REQUIRED)
find_program(OMNISTORE_PROTOC_GEN_GOGO_EXECUTABLE protoc-gen-gogo REQUIRED)

set(OMNISTORE_PROTOCOL_GENERATOR
  "${PROJECT_SOURCE_DIR}/tools/protocol-gen/build.sh")

set(OMNISTORE_PROTOCOL_SOURCES
  "${PROJECT_SOURCE_DIR}/api/proto/monitor/monitor.proto"
  "${PROJECT_SOURCE_DIR}/api/proto/chunkserver/chunkserver.proto"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/protocol/node_msg.proto"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/protocol/raft_msg.proto"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/protocol/internal_osd.proto"
  "${OMNISTORE_PROTOCOL_GENERATOR}"
)

set(OMNISTORE_CPP_PROTOCOL_OUTPUTS
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/node_msg.pb.h"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/node_msg.pb.cc"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/raft_msg.pb.h"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/raft_msg.pb.cc"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/internal_osd.pb.h"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/internal_osd.pb.cc"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/chunkserver.pb.h"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/chunkserver.pb.cc"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/monitor.pb.h"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/monitor.pb.cc"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/monitor.grpc.pb.h"
  "${PROJECT_SOURCE_DIR}/src/chunkserver/transport/generated/monitor.grpc.pb.cc"
)

set(OMNISTORE_GO_PROTOCOL_OUTPUTS
  "${PROJECT_SOURCE_DIR}/src/monitor/transport/protocol/generated/messages.pb.go"
  "${PROJECT_SOURCE_DIR}/sdk/go/internal/protocol/monitorpb/messages.pb.go"
  "${PROJECT_SOURCE_DIR}/sdk/go/internal/protocol/chunkserverpb/chunkserver.pb.go"
)

add_custom_command(
  OUTPUT ${OMNISTORE_CPP_PROTOCOL_OUTPUTS}
  COMMAND "${OMNISTORE_BASH_EXECUTABLE}" "${OMNISTORE_PROTOCOL_GENERATOR}" --buildtype cpp
  WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}"
  DEPENDS ${OMNISTORE_PROTOCOL_SOURCES}
  COMMENT "Generating C++ protobuf and gRPC sources"
  VERBATIM
)

add_custom_command(
  OUTPUT ${OMNISTORE_GO_PROTOCOL_OUTPUTS}
  COMMAND "${OMNISTORE_BASH_EXECUTABLE}" "${OMNISTORE_PROTOCOL_GENERATOR}" --buildtype golang
  WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}"
  DEPENDS ${OMNISTORE_PROTOCOL_SOURCES}
  COMMENT "Generating Go protobuf sources"
  VERBATIM
)

add_custom_target(omnistore_protocol_cpp DEPENDS ${OMNISTORE_CPP_PROTOCOL_OUTPUTS})
add_custom_target(omnistore_protocol_go DEPENDS ${OMNISTORE_GO_PROTOCOL_OUTPUTS})
add_custom_target(omnistore_protocol
  DEPENDS omnistore_protocol_cpp omnistore_protocol_go)
