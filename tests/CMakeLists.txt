# Cross-component and cluster-facing tests live under the integration suite.
# Pure unit tests remain next to the implementation in
# src/chunkserver/tests.

set(OSD_INTEGRATION_TEST_INCLUDE_DIRS
  ${COMMON_INCLUDE_DIRS}
  ${CMAKE_CURRENT_SOURCE_DIR}/integration/omnistore/cluster
)

add_executable(raft_membership
  integration/omnistore/cluster/osd_client.cc
  integration/omnistore/cluster/raft_membership.cc
)
target_include_directories(raft_membership PRIVATE ${OSD_INTEGRATION_TEST_INCLUDE_DIRS})
target_link_libraries(raft_membership
  PUBLIC
    runtime
    chunkserver_protocol
    internal_osd
    transport
)

add_executable(snapshot_pg_stress
  integration/omnistore/cluster/osd_client.cc
  integration/omnistore/cluster/snapshot_pg_stress.cc
)
target_include_directories(snapshot_pg_stress PRIVATE ${OSD_INTEGRATION_TEST_INCLUDE_DIRS})
target_link_libraries(snapshot_pg_stress
  PUBLIC
    runtime
    chunkserver_protocol
    internal_osd
    transport
)

# This demo exercises Raft DiskLog and is not a standalone LocalStore test.
add_executable(localstore_demo_test
  integration/omnistore/localstore/test.cc
)
target_include_directories(localstore_demo_test PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(localstore_demo_test PRIVATE omnistore_localstore raftgroup omnistore_internal_osd omnistore_immutable_pg)

add_executable(blobpool_test
  integration/omnistore/localstore/blobpool_test.cc
)
target_include_directories(blobpool_test PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(blobpool_test PRIVATE omnistore_localstore)

add_executable(logstore_test integration/omnistore/localstore/logstore_test.cc)
target_include_directories(logstore_test PRIVATE ${COMMON_INCLUDE_DIRS})
target_link_libraries(logstore_test PRIVATE omnistore_localstore)

add_executable(localstore_smoke integration/omnistore/localstore/storage_smoke.cc)
target_link_libraries(localstore_smoke PRIVATE omnistore_localstore)
target_link_options(localstore_smoke PRIVATE
  LINKER:--wrap=spdk_bdev_flush LINKER:--wrap=spdk_blob_io_writev)
