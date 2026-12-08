compile_library(
  NAME localstore
  SRCS
    objectstore/object_store.cc
    objectstore/blob_recovery.cc
    logstore/log_store.cc
    storage_manager.cc
    device_config.cc
    core/blob_manager.cc
    kvstore/kv_store.cc
    kvstore/kv_checkpoint.cc
    core/blob_pool.cc

  DEPS
  spdk::spdk
  chunkserver_config
  absl::flat_hash_map
  omnistore_runtime
  omnistore_chunkserver_observability

  COPTS
  -Wno-error=unused-variable
  -Wno-error=pointer-arith # 对void*进行加减运算
  -Wno-error=write-strings # 把常量字符串当char*使用
)
