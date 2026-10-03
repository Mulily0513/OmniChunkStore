add_subdirectory(mutable)

compile_library(
  NAME pg
  SRCS
    manager.cc
  DEPS
    mutable_pg
    monitor_client
    runtime
)
