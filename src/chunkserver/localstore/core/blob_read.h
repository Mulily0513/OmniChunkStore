// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include <spdk/blob.h>
#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <limits>
#include <new>

namespace localstore {
namespace detail {
// All child completions run on the caller's SPDK thread. The submission pin
// prevents synchronous completions from freeing the batch inside the loop.
struct blob_read_batch {
    uint64_t remaining{1};
    int error{0};
    spdk_blob_op_complete done;
    void* arg;

    static void complete(void* arg, int rc) {
        auto* batch = static_cast<blob_read_batch*>(arg);
        if (rc && !batch->error) batch->error = rc;
        if (--batch->remaining != 0) return;
        const auto done = batch->done;
        const auto context = batch->arg;
        const auto error = batch->error;
        delete batch;
        done(context, error);
    }
};
} // namespace detail

// SPDK's scalar BlobStore read serializes operations crossing cluster
// boundaries. Submit disjoint cluster reads through the same native API, and
// retain the caller's buffer/pins until EVERY child completes, including errors.
// No physical-LBA assumptions, disk-format changes, cache or new I/O engine.
inline void read_blob_clusters(spdk_blob* blob, spdk_io_channel* channel,
                               void* buffer, uint64_t offset, uint64_t length,
                               uint64_t cluster_units, uint64_t unit_bytes,
                               spdk_blob_op_complete done, void* arg) {
    if (!cluster_units || !unit_bytes ||
        offset > std::numeric_limits<uint64_t>::max() - length ||
        length > std::numeric_limits<size_t>::max() / unit_bytes) {
        done(arg, -EINVAL);
        return;
    }
    if (length <= cluster_units - offset % cluster_units) {
        spdk_blob_io_read(blob, channel, buffer, offset, length, done, arg);
        return;
    }
    auto* batch = new (std::nothrow) detail::blob_read_batch{1, 0, done, arg};
    if (!batch) { done(arg, -ENOMEM); return; }
    auto* cursor = static_cast<char*>(buffer);
    while (length) {
        const auto count = std::min(length, cluster_units - offset % cluster_units);
        ++batch->remaining;
        spdk_blob_io_read(blob, channel, cursor, offset, count,
                         detail::blob_read_batch::complete, batch);
        cursor += count * unit_bytes;
        offset += count;
        length -= count;
    }
    detail::blob_read_batch::complete(batch, 0);
}
} // namespace localstore
