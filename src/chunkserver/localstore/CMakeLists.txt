compile_library(
  NAME localstore
  SRCS
    objectstore/object_store.cc
    logstore/rolling_blob.cc
    buffer_pool.cc
    spdk_buffer.cc
    storage_manager.cc
    core/blob_manager.cc
    kvstore/kv_store.cc
    kvstore/kv_checkpoint.cc
    core/blob_pool.cc

  DEPS
  spdk::spdk
  absl::flat_hash_map
  omnistore_runtime
  omnistore_chunkserver_observability

  COPTS
  -Wno-error=unused-variable
  -Wno-error=pointer-arith # 对void*进行加减运算
  -Wno-error=write-strings # 把常量字符串当char*使用
)
