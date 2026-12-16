// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "runtime/memory/spdk_buffer.h"
#include <spdk/blob.h>
#include <spdk/env.h>
#include <functional>
#include <memory>
#include <tuple>

#include <span>

class rolling_blob;

struct rblob_rw_result {
    uint64_t start_pos;
    uint64_t len;
};

using rblob_rw_complete = std::function<void (void *, rblob_rw_result, int)>;
using rblob_op_complete = std::function<void (void *, int)>;
using check_and_handle_data_func = std::function<std::tuple<bool, uint64_t, uint64_t> (buffer_list &, uint64_t)>;

namespace localstore {

// Owns a RollingBlob on its SPDK shard. Encoding and compatibility recovery
// belong to the caller when using the legacy byte-range operations.
class log_store {
public:
    explicit log_store(rolling_blob* blob);
    ~log_store();

    using open_complete = std::function<void(std::unique_ptr<log_store>, int)>;
    static void create(spdk_blob_store*, spdk_io_channel*, uint64_t bytes,
                       const spdk_blob_xattr_opts&, open_complete);
    static void open(spdk_blob_store*, spdk_io_channel*, spdk_blob_id, open_complete);
    static std::unique_ptr<log_store> adopt(spdk_blob_store*, spdk_io_channel*, spdk_blob*);
    // Owner-shard entry points. Adopt consumes the open recovery handle.
    static void create(uint32_t shard, uint64_t bytes, const spdk_blob_xattr_opts&, open_complete);
    static std::unique_ptr<log_store> adopt(uint32_t shard, spdk_blob*);
    void load_legacy_bounds(rblob_op_complete, void*);

    // Sequences in the checksummed format are the logical byte positions of
    // record headers. They are ordered, directly addressable and need no
    // separate index. Truncation permits reuse of the removed positions.
    static constexpr uint64_t record_alignment = 4096;
    struct record {
        std::unique_ptr<void, decltype(&spdk_free)> data{nullptr, spdk_free};
        uint64_t size = 0;
        uint64_t next = 0;
    };
    using read_complete = std::function<void(record, int)>;

    // Each nonempty payload is DMA backed and block aligned in size. Payload
    // buffers remain owned by the caller until completion. One batch is one
    // RollingBlob append. Completion reports I/O, before the durability fence.
    void append_record(buffer_list& payload, rblob_rw_complete done, void* arg) {
        append_records(std::span{&payload, 1}, std::move(done), arg);
    }
    void append_records(std::span<buffer_list> payloads, rblob_rw_complete done, void* arg);
    void read_record(uint64_t sequence, read_complete done);
    using scan_visitor = std::function<void(uint64_t, const record&)>;
    // Visit [first, front_pos()) in order. Views are valid during the visit.
    void scan(uint64_t first, scan_visitor visit, rblob_op_complete done, void* arg);
    // Load only the checkpointed range, validating every frame and checksum.
    void recover(rblob_op_complete done, void* arg);
    // Flush data, persist the range, then flush metadata. The caller serializes
    // operations and must stop using this handle after a failed durability fence.
    void flush(uint32_t shard, rblob_op_complete done, void* arg);
    // Keep [first, end), where the positions are known record boundaries. The
    // reclaimed space becomes reusable only after the durability fence.
    void trim(uint64_t first, uint32_t shard, rblob_op_complete done, void* arg);
    void truncate(uint64_t end, uint32_t shard, rblob_op_complete done, void* arg);

    // Legacy Raft and KV WAL keep their existing on-disk framing, cursor
    // recovery, and durability policy. These operations issue the same I/O.
    void append(buffer_list data, rblob_rw_complete cb, void* arg);
    void read(uint64_t pos, uint64_t length, buffer_list data, rblob_rw_complete cb,
              void* arg, bool recovery = false);
    void read(uint64_t pos, uint64_t length, spdk_buffer data, rblob_rw_complete cb,
              void* arg, bool recovery = false);
    void recover_legacy(check_and_handle_data_func decode, rblob_op_complete cb, void* arg);
    void trim_back(uint64_t length, rblob_op_complete cb, void* arg);
    void trim_front(uint64_t length, rblob_op_complete cb, void* arg);
    void close(rblob_op_complete cb, void* arg);
    void remove_blob(uint32_t shard, rblob_op_complete cb, void* arg);
    uint64_t back_pos() const;
    uint64_t front_pos() const;
    uint64_t used() const;
    uint64_t size() const;
    uint64_t remain() const;
    void finish_legacy_replay(uint64_t pos);
    bool should_trim(float threshold) const;
    uint64_t get_trim_pos(float fraction) const;
    std::string dump_state() const;

private:
    std::unique_ptr<rolling_blob> _blob;
    bool _closed = false;
    bool _failed = false;
};
}
