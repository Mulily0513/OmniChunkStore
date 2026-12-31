add_executable(test_raft_core ../pg/mutable/raftgroup/core/test_raft_core.cc)
target_link_libraries(test_raft_core PRIVATE omnistore_raft_core)

add_executable(test_snapshot_size test_snapshot_size.cc)
target_include_directories(test_snapshot_size PRIVATE ${COMMON_INCLUDE_DIRS})
target_compile_options(test_snapshot_size PRIVATE -UNDEBUG)
target_link_libraries(test_snapshot_size PRIVATE raft_msg)

find_package(absl REQUIRED)
find_package(OpenSSL REQUIRED)

add_executable(test_pg_boundary test_pg_boundary.cc pg_boundary_peer.cc)
target_link_libraries(test_pg_boundary PRIVATE pg)

add_executable(test_object_destroy test_object_destroy.cc)
target_link_libraries(test_object_destroy PRIVATE localstore)
target_link_options(test_object_destroy PRIVATE
  LINKER:--wrap=spdk_blob_close LINKER:--wrap=spdk_bs_delete_blob)

add_executable(test_immutable test_immutable.cc)
target_link_libraries(test_immutable PRIVATE immutable_pg prometheus-cpp::core)
target_link_options(test_immutable PRIVATE LINKER:--wrap=spdk_blob_sync_md
  LINKER:--wrap=spdk_blob_io_write LINKER:--wrap=spdk_blob_io_read)


add_executable(test_connect_cache test_connect_cache.cc)
target_link_libraries(test_connect_cache PRIVATE transport)
add_executable(test_controlplane_view test_controlplane_view.cc)
target_link_libraries(test_controlplane_view PRIVATE service)

add_executable(test_flush_batcher test_flush_batcher.cc)
target_include_directories(test_flush_batcher PRIVATE ${COMMON_INCLUDE_DIRS})

add_executable(test_blob_read test_blob_read.cc)
target_include_directories(test_blob_read PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

add_executable(test_buffer_pool test_buffer_pool.cc ../runtime/memory/buffer_pool.cc ../runtime/memory/spdk_buffer.cc)
add_executable(test_dma_buffer_pool test_dma_buffer_pool.cc ../runtime/memory/dma_buffer_pool.cc)
target_include_directories(test_dma_buffer_pool PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

add_executable(test_rdma_client_busy_list
  test_rdma_client_busy_list.cc
  ../runtime/memory/dma_buffer_pool.cc
)
target_link_libraries(test_rdma_client_busy_list PRIVATE protobuf::libprotobuf)
target_include_directories(test_rdma_client_busy_list PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

add_executable(test_rdma_memory_pool
  test_rdma_memory_pool.cc
  ../runtime/memory/dma_buffer_pool.cc
)
target_link_libraries(test_rdma_memory_pool PRIVATE protobuf::libprotobuf)
target_include_directories(test_rdma_memory_pool PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

target_include_directories(test_buffer_pool PRIVATE
  ${COMMON_INCLUDE_DIRS}
  ${OMNISTORE_DEPS_INSTALL_DIR}/include
  ${OMNISTORE_SPDK_BUILD_DIR}/include
)

add_executable(test_metric_handles test_metric_handles.cc)
target_include_directories(test_metric_handles PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(test_metric_handles PRIVATE prometheus-cpp::core)

add_executable(test_tcp_server test_tcp_server.cc)
target_link_libraries(test_tcp_server PRIVATE tcp chunkserver_protocol)

add_executable(test_tcp_client test_tcp_client.cc)
target_link_libraries(test_tcp_client PRIVATE tcp chunkserver_protocol)

add_executable(test_protobuf_frame test_protobuf_frame.cc)
target_link_libraries(test_protobuf_frame PRIVATE tcp chunkserver_protocol)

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

add_executable(test_raft_log_trim test_raft_log_trim.cc)
target_include_directories(test_raft_log_trim PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(test_raft_log_trim PRIVATE spdk::spdk absl::flat_hash_map)

add_executable(test_log_buffer_exhaustion
  test_log_buffer_exhaustion.cc
  ../pg/mutable/raftgroup/raft_log.cc
  ../runtime/memory/spdk_buffer.cc
)
target_include_directories(test_log_buffer_exhaustion PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(test_log_buffer_exhaustion PRIVATE spdk::spdk absl::flat_hash_map)
target_link_options(test_log_buffer_exhaustion PRIVATE
  LINKER:--wrap=spdk_blob_io_readv LINKER:--wrap=spdk_blob_io_writev
  LINKER:--wrap=spdk_blob_io_read LINKER:--wrap=spdk_blob_get_id)

add_executable(test_runtime_lifecycle test_runtime_lifecycle.cc)
target_link_libraries(test_runtime_lifecycle PRIVATE omnistore_runtime chunkserver_config)
