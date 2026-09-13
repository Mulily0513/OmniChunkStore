compile_library(
  NAME runtime
  SRCS
    core_sharded.cc
    get_core.cc
  DEPS
    spdk::spdk
    numa
  COPTS
    -Wno-error=unused-variable
    -Wno-error=pointer-arith
    -Wno-error=write-strings
)
