compile_library(
  NAME immutable_pg
  SRCS pg.cc recovery.cc repair.cc
  DEPS localstore runtime internal_osd chunkserver_protocol transport
)
