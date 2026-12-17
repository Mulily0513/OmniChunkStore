add_subdirectory(raftgroup)

compile_library(
  NAME mutable_pg
  SRCS
    pg.cc
    pg_io.cc
    runtime.cc
    chunk_state_machine.cc
  DEPS
    prometheus-cpp::core
    raftgroup
    chunkserver_protocol
    internal_osd
    localstore
    runtime
)
