// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "localstore/core/blob_manager.h"

using pg_blob_index = std::map<std::string, spdk_blob*>;

// The indexes must outlive scanning. Each shard writes only to its own index.
void register_pg_blob_recovery(blob_scan_handlers& handlers, std::vector<pg_blob_index>& indexes);
