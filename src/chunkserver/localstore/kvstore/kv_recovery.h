// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "localstore/core/blob_manager.h"

#include <memory>

struct kv_recovery {
    spdk_blob_id wal = 0;
    spdk_blob_id checkpoint = 0;
    spdk_blob_id new_checkpoint = 0;
    spdk_blob_id retired_checkpoint = 0;
};

void register_kv_blob_recovery(blob_scan_handlers& handlers,
    const std::shared_ptr<std::vector<kv_recovery>>& recovered);
