find_package(OpenSSL REQUIRED)
compile_library(
  NAME immutable_pg
  SRCS pg.cc replication.cc recovery.cc
  DEPS localstore runtime internal_osd chunkserver_protocol transport raftgroup OpenSSL::Crypto
       omnistore_chunkserver_observability
)
