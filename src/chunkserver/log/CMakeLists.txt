compile_library(
  NAME chunkserver_log
  SRCS
    config.cc
  DEPS
    spdk::spdk
)
