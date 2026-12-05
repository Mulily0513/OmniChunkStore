find_package(absl REQUIRED)
find_package(OpenSSL REQUIRED)

add_executable(test_pg_boundary test_pg_boundary.cc pg_boundary_peer.cc)
target_link_libraries(test_pg_boundary PRIVATE pg)

add_executable(test_immutable test_immutable.cc)
target_link_libraries(test_immutable PRIVATE immutable_pg)

add_executable(test_monitor_reconnect test_monitor_reconnect.cc)
target_link_libraries(test_monitor_reconnect PRIVATE omnistore_monitor_client)

add_executable(test_flush_batcher test_flush_batcher.cc)
target_include_directories(test_flush_batcher PRIVATE ${COMMON_INCLUDE_DIRS})

add_executable(test_blob_read test_blob_read.cc)
target_include_directories(test_blob_read PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

add_executable(test_buffer_pool test_buffer_pool.cc ../localstore/buffer_pool.cc)
target_include_directories(test_buffer_pool PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

add_executable(test_metric_handles test_metric_handles.cc)
target_include_directories(test_metric_handles PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(test_metric_handles PRIVATE prometheus-cpp::core)

add_executable(test_tcp_server test_tcp_server.cc)
target_include_directories(test_tcp_server PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)
target_link_libraries(test_tcp_server PRIVATE chunkserver_protocol pthread)

add_executable(test_tcp_client test_tcp_client.cc)
target_include_directories(test_tcp_client PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)
target_link_libraries(test_tcp_client PRIVATE chunkserver_protocol pthread)

add_executable(test_protobuf_frame test_protobuf_frame.cc)
target_include_directories(test_protobuf_frame PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(test_protobuf_frame PRIVATE chunkserver_protocol pthread)

add_executable(test_object_xattr test_object_xattr.cc)
target_include_directories(test_object_xattr PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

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
