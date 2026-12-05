add_subdirectory(mutable)
add_subdirectory(immutable)

compile_library(
  NAME pg
  SRCS
    manager.cc
  DEPS
    mutable_pg
    immutable_pg
    monitor_client
    runtime
)
