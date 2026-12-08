compile_library(
  NAME chunkserver_config
  SRCS
    config.cc
  DEPS runtime spdk::spdk
)
