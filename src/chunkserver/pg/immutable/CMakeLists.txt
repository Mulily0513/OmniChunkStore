pkg_check_modules(ISA_L REQUIRED IMPORTED_TARGET libisal)
find_package(OpenSSL REQUIRED)

compile_library(
  NAME immutable_pg
  SRCS pg.cc recovery.cc repair.cc erasure.cc export.cc migration.cc transfer.cc
  DEPS localstore runtime internal_osd chunkserver_protocol transport
  LINKOPTS PkgConfig::ISA_L OpenSSL::Crypto
)
