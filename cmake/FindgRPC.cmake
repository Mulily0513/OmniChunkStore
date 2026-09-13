# Map Debian's pkg-config-only gRPC development package to the imported target
# names expected by OpenTelemetry C++. This file only describes the installed
# gRPC dependency; it does not provide an RPC implementation.
find_package(PkgConfig REQUIRED)
pkg_check_modules(GRPCPP REQUIRED IMPORTED_TARGET grpc++)

if(NOT TARGET gRPC::grpc++)
  add_library(gRPC::grpc++ INTERFACE IMPORTED)
  set_target_properties(gRPC::grpc++ PROPERTIES
    INTERFACE_INCLUDE_DIRECTORIES "${GRPCPP_INCLUDE_DIRS}"
    INTERFACE_LINK_LIBRARIES PkgConfig::GRPCPP)
endif()

set(gRPC_FOUND TRUE)
set(gRPC_VERSION "${GRPCPP_VERSION}")
