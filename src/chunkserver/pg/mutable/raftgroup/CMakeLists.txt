add_subdirectory(core)

compile_library(
  NAME raftgroup
  SRCS
    disk_log.cc
    pg_group.cc
    raft_log.cc
    raft_node.cc
    raft_server.cc
    raft_apply.cc
    raft_storage.cc
    raft_snapshot.cc
    raft_client_protocol.cc
    append_entry_buffer.cc
    configuration_manager.cc
  DEPS
    omnistore_raft_core
    spdk::spdk
    raft_msg
    transport
    runtime
    localstore
)
