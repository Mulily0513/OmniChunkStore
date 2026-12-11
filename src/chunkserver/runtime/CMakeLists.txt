compile_library(
  NAME runtime
  SRCS
    core_sharded.cc
    get_core.cc
    memory/buffer_pool.cc
    memory/dma_buffer_pool.cc
    memory/spdk_buffer.cc
  DEPS
    spdk::spdk
    numa
  COPTS
    -Wno-error=unused-variable
    -Wno-error=pointer-arith
    -Wno-error=write-strings
)
