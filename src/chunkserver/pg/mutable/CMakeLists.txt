add_subdirectory(raftgroup)

compile_library(
  NAME mutable_pg
  SRCS
    pg.cc
    runtime.cc
    chunk_state_machine.cc
  DEPS
    raftgroup
    chunkserver_protocol
    internal_osd
    localstore
    runtime
    omnistore_chunkserver_observability
)
