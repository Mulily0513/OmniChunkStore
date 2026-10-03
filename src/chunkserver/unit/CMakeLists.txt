find_package(absl REQUIRED)
find_package(OpenSSL REQUIRED)

add_executable(test_pg_boundary test_pg_boundary.cc pg_boundary_peer.cc)
target_link_libraries(test_pg_boundary PRIVATE pg)

# Standalone utility tests.  These tests predate the SPDK integration tests and
# intentionally keep a small executable-per-component shape so they can also
# be run from the Docker baseline test.
add_executable(test_itos test_itos.cc)
target_include_directories(test_itos PRIVATE ${COMMON_INCLUDE_DIRS})

add_executable(test_md5 test_md5.cc)
target_include_directories(test_md5 PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(test_md5 PRIVATE OpenSSL::Crypto)

add_executable(test_overload test_overload.cc)
target_include_directories(test_overload PRIVATE
  ${COMMON_INCLUDE_DIRS}
)

add_executable(test_units test_units.cc)
target_include_directories(test_units PRIVATE ${COMMON_INCLUDE_DIRS})

add_executable(test_varint test_varint.cc)
target_include_directories(test_varint PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  # SPDK may be available only in its host-mounted build tree when the
  # dependency install volume was recreated while its CMake stamp survived.
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)
