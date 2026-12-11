// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "localstore/core/blob_manager.h"

#include "localstore/objectstore/blob_recovery.h"

class pg_manager;

class pg_recovery {
public:
    blob_scan_handlers scan_handlers(uint32_t shards);

private:
    friend class pg_manager;
    using partition_index = std::map<std::string, spdk_blob*>;
    std::vector<partition_index> _partitions;
    std::vector<partition_index> _decision_logs;
    std::vector<localstore::object_blob_index> _objects;
};
