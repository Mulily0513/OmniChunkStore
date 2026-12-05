// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "localstore/core/rolling_blob.h"

#include <span>

namespace localstore {

// Owns a RollingBlob on its SPDK shard. Encoding and compatibility recovery
// belong to the caller when using the legacy byte-range operations.
class log_store {
public:
    explicit log_store(rolling_blob* blob) : _blob(blob) {}
    ~log_store() { if (_blob && !_closed) _blob->stop(); }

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
    void append(buffer_list data, rblob_rw_complete cb, void* arg) {
        _blob->append(std::move(data), std::move(cb), arg);
    }
    void read(uint64_t pos, uint64_t length, buffer_list data, rblob_rw_complete cb,
              void* arg, bool recovery = false) {
        _blob->read(pos, length, std::move(data), std::move(cb), arg, recovery);
    }
    void read(uint64_t pos, uint64_t length, spdk_buffer data, rblob_rw_complete cb,
              void* arg, bool recovery = false) {
        _blob->read(pos, length, data, std::move(cb), arg, recovery);
    }
    void recover_legacy(check_and_handle_data_func decode, rblob_op_complete cb, void* arg) {
        _blob->load(std::move(cb), arg, std::move(decode));
    }
    void trim_back(uint64_t length, rblob_op_complete cb, void* arg) {
        _blob->trim_back(length, std::move(cb), arg);
    }
    void trim_front(uint64_t length, rblob_op_complete cb, void* arg) {
        _blob->trim_front(length, std::move(cb), arg);
    }
    void close(rblob_op_complete cb, void* arg);
    void remove_blob(spdk_blob_store* store, rblob_op_complete cb, void* arg) {
        _blob->remove_blob(store, std::move(cb), arg);
    }
    uint64_t back_pos() const { return _blob->back_pos(); }
    uint64_t front_pos() const { return _blob->front_pos(); }
    uint64_t used() const { return _blob->used(); }
    uint64_t size() const { return _blob->size(); }
    uint64_t remain() const { return _blob->remain(); }
    void set_front(uint64_t pos) { _blob->set_front(pos); }
    bool should_trim(float threshold) const { return _blob->should_trim(threshold); }
    uint64_t get_trim_pos(float fraction) const { return _blob->get_trim_pos(fraction); }
    std::string dump_state() const { return _blob->dump_state(); }

private:
    std::unique_ptr<rolling_blob> _blob;
    bool _closed = false;
    bool _failed = false;
};
}
