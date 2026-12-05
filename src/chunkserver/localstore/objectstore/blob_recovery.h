// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/object_store.h"

namespace localstore {
using object_blob_index = std::map<std::string, object_store::container>;

// The index must outlive the scan. Each shard writes only to its own index.
void register_object_blob_recovery(blob_scan_handlers& handlers,
                                   std::vector<object_blob_index>& indexes);

void take_recovered_objects(uint32_t shard, const object_store::container& objects);
}
