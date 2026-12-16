// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "localstore/logstore/rolling_blob.h"
#include "localstore/core/blob_manager.h"

#include <spdk/crc32.h>

namespace localstore {
namespace {
constexpr uint32_t magic = 0x31474f4c;
constexpr auto block = log_store::record_alignment;

uint32_t checksum(buffer_list& payload) {
    uint32_t crc = 0;
    for (auto& buffer : payload) {
        crc = spdk_crc32c_update(buffer.get_buf(), buffer.size(), crc);
    }
    return crc;
}

struct batch {
    buffer_list data;
    std::unique_ptr<void, decltype(&spdk_free)> headers{nullptr, spdk_free};
    rblob_rw_complete done;
    void* arg;
};
}

log_store::log_store(rolling_blob* blob) : _blob(blob) {}
log_store::~log_store() { if (_blob && !_closed) _blob->stop(); }

void log_store::create(uint32_t shard, uint64_t bytes, const spdk_blob_xattr_opts& attrs,
                       open_complete done) {
    create(global_blobstore(shard), global_io_channel(shard), bytes, attrs, std::move(done));
}

std::unique_ptr<log_store> log_store::adopt(uint32_t shard, spdk_blob* blob) {
    return adopt(global_blobstore(shard), global_io_channel(shard), blob);
}

void log_store::create(spdk_blob_store* bs, spdk_io_channel* channel, uint64_t bytes,
                       const spdk_blob_xattr_opts& xattrs, open_complete done) {
    make_rolling_blob(bs, channel, bytes, [done = std::move(done)](void*, rolling_blob* blob, int rc) {
        done(blob ? std::make_unique<log_store>(blob) : nullptr, rc);
    }, nullptr, &xattrs);
}

void log_store::open(spdk_blob_store* bs, spdk_io_channel* channel, spdk_blob_id id, open_complete done) {
    open_rolling_blob(id, bs, channel, [done = std::move(done)](void*, rolling_blob* blob, int rc) {
        done(blob ? std::make_unique<log_store>(blob) : nullptr, rc);
    }, nullptr);
}

std::unique_ptr<log_store> log_store::adopt(spdk_blob_store* bs, spdk_io_channel* channel, spdk_blob* blob) {
    return std::make_unique<log_store>(make_rolling_blob(bs, channel, blob));
}

void log_store::load_legacy_bounds(rblob_op_complete cb, void* arg) {
    _blob->load_md(std::move(cb), arg);
}

void log_store::append(buffer_list data, rblob_rw_complete cb, void* arg) {
    _blob->append(std::move(data), std::move(cb), arg);
}

void log_store::read(uint64_t pos, uint64_t length, buffer_list data, rblob_rw_complete cb,
                     void* arg, bool recovery) {
    _blob->read(pos, length, std::move(data), std::move(cb), arg, recovery);
}

void log_store::read(uint64_t pos, uint64_t length, spdk_buffer data, rblob_rw_complete cb,
                     void* arg, bool recovery) {
    _blob->read(pos, length, data, std::move(cb), arg, recovery);
}

void log_store::recover_legacy(check_and_handle_data_func decode, rblob_op_complete cb, void* arg) {
    _blob->load(std::move(cb), arg, std::move(decode));
}

void log_store::trim_back(uint64_t length, rblob_op_complete cb, void* arg) {
    _blob->trim_back(length, std::move(cb), arg);
}

void log_store::trim_front(uint64_t length, rblob_op_complete cb, void* arg) {
    _blob->trim_front(length, std::move(cb), arg);
}

void log_store::remove_blob(uint32_t shard, rblob_op_complete cb, void* arg) {
    _blob->remove_blob(global_blobstore(shard), std::move(cb), arg);
}

uint64_t log_store::back_pos() const { return _blob->back_pos(); }
uint64_t log_store::front_pos() const { return _blob->front_pos(); }
uint64_t log_store::used() const { return _blob->used(); }
uint64_t log_store::size() const { return _blob->size(); }
uint64_t log_store::remain() const { return _blob->remain(); }
void log_store::finish_legacy_replay(uint64_t pos) { _blob->set_front(pos); }
bool log_store::should_trim(float threshold) const { return _blob->should_trim(threshold); }
uint64_t log_store::get_trim_pos(float fraction) const { return _blob->get_trim_pos(fraction); }
std::string log_store::dump_state() const { return _blob->dump_state(); }

void log_store::append_records(std::span<buffer_list> payloads, rblob_rw_complete done, void* arg) {
    const auto start = front_pos();
    uint64_t end = start;
    for (auto& payload : payloads) {
        const auto size = payload.bytes();
        if (size == 0 || size % block) {
            done(arg, {start, 0}, -EINVAL);
            return;
        }
        const auto available = remain() - (end - start);
        if (available < block || size > available - block || UINT64_MAX - end < block + size) {
            done(arg, {start, 0}, -ENOSPC);
            return;
        }
        end += block + size;
    }
    if (payloads.empty() || _failed) {
        done(arg, {start, 0}, _failed ? -EIO : -EINVAL);
        return;
    }

    auto pending = std::make_unique<batch>();
    pending->headers.reset(spdk_zmalloc(payloads.size() * block, block, nullptr,
                                       SPDK_ENV_SOCKET_ID_ANY, SPDK_MALLOC_DMA));
    if (!pending->headers) {
        done(arg, {start, 0}, -ENOMEM);
        return;
    }
    auto* bytes = static_cast<char*>(pending->headers.get());
    uint64_t sequence = start;
    for (auto& payload : payloads) {
        spdk_buffer header(bytes, block);
        PutFixed32(header, magic);
        PutFixed64(header, sequence);
        PutFixed64(header, payload.bytes());
        PutFixed32(header, checksum(payload));
        pending->data.append_buffer(header);
        // append_buffer(buffer_list&) splices descriptors, so copy the
        // descriptors only. The DMA payload stays in the caller's buffers.
        for (const auto& buffer : payload) pending->data.append_buffer(buffer);
        bytes += block;
        sequence += block + payload.bytes();
    }
    auto data = std::move(pending->data);
    pending->done = std::move(done);
    pending->arg = arg;
    append(std::move(data), [this](void* arg, rblob_rw_result result, int rc) {
        std::unique_ptr<batch> pending(static_cast<batch*>(arg));
        if (rc) _failed = true;
        pending->done(pending->arg, result, rc);
    }, pending.release());
}

void log_store::read_record(uint64_t sequence, read_complete done) {
    if (sequence < back_pos() || sequence > front_pos() || front_pos() - sequence < block ||
        sequence % block) {
        done({}, -ENOENT);
        return;
    }
    auto* header = static_cast<char*>(spdk_malloc(block, block, nullptr, SPDK_ENV_SOCKET_ID_ANY, SPDK_MALLOC_DMA));
    if (!header) { done({}, -ENOMEM); return; }
    read(sequence, block, spdk_buffer(header, block),
        [this, header, sequence, done = std::move(done)](void*, rblob_rw_result, int rc) mutable {
            std::unique_ptr<void, decltype(&spdk_free)> memory(header, spdk_free);
            if (rc) { done({}, rc); return; }
            spdk_buffer frame(header, block);
            uint32_t type = 0, crc = 0;
            uint64_t pos = 0, size = 0;
            if (!GetFixed32(frame, type) || !GetFixed64(frame, pos) || !GetFixed64(frame, size) ||
                !GetFixed32(frame, crc) || type != magic || pos != sequence ||
                !size || size % block || size > front_pos() - sequence - block) {
                done({}, -EBADMSG);
                return;
            }

            auto* data = static_cast<char*>(spdk_malloc(size, block, nullptr, SPDK_ENV_SOCKET_ID_ANY, SPDK_MALLOC_DMA));
            if (!data) { done({}, -ENOMEM); return; }
            read(sequence + block, size, spdk_buffer(data, size),
                [data, size, sequence, crc, done = std::move(done)](void*, rblob_rw_result, int rc) mutable {
                    record result;
                    result.data.reset(data);
                    if (!rc && spdk_crc32c_update(data, size, 0) != crc) rc = -EBADMSG;
                    if (rc) { done({}, rc); return; }
                    result.size = size;
                    result.next = sequence + block + size;
                    done(std::move(result), 0);
                }, nullptr);
        }, nullptr);
}

void log_store::scan(uint64_t sequence, scan_visitor visit, rblob_op_complete done, void* arg) {
    if (sequence == front_pos()) { done(arg, 0); return; }
    read_record(sequence, [this, sequence, visit = std::move(visit), done = std::move(done), arg]
                (record result, int rc) mutable {
        if (rc) { done(arg, rc); return; }
        if (visit) visit(sequence, result);
        result.data.reset();
        scan(result.next, std::move(visit), std::move(done), arg);
    });
}

void log_store::recover(rblob_op_complete done, void* arg) {
    _blob->load_md([this, done = std::move(done)](void* arg, int rc) mutable {
        if (!rc && (back_pos() > front_pos() || used() > size() || back_pos() % block || front_pos() % block))
            rc = -EBADMSG;
        if (rc) { _failed = true; done(arg, rc); return; }
        _blob->set_back(back_pos());
        _blob->set_front(front_pos());
        scan(back_pos(), {}, [this, done = std::move(done)](void* arg, int rc) {
            if (rc) _failed = true;
            done(arg, rc);
        }, arg);
    }, arg);
}

void log_store::flush(uint32_t shard, rblob_op_complete done, void* arg) {
    if (_failed) { done(arg, -EIO); return; }
    auto finish = [this, done = std::move(done), arg](int rc) {
        if (rc) _failed = true;
        done(arg, rc);
    };
    storage_flush(shard, [this, shard, finish = std::move(finish)](int rc) mutable {
        if (rc) { finish(rc); return; }
        _blob->sync_md([shard, finish = std::move(finish)](void*, int rc) mutable {
            if (rc) { finish(rc); return; }
            storage_flush(shard, std::move(finish));
        }, nullptr);
    });
}

void log_store::trim(uint64_t first, uint32_t shard, rblob_op_complete done, void* arg) {
    if (_failed || first < back_pos() || first > front_pos() || first % block) {
        done(arg, _failed ? -EIO : -EINVAL);
        return;
    }
    _blob->set_back(first);
    flush(shard, std::move(done), arg);
}

void log_store::truncate(uint64_t end, uint32_t shard, rblob_op_complete done, void* arg) {
    if (_failed || end < back_pos() || end > front_pos() || end % block) {
        done(arg, _failed ? -EIO : -EINVAL);
        return;
    }
    _blob->set_front(end);
    flush(shard, std::move(done), arg);
}

void log_store::close(rblob_op_complete cb, void* arg) {
    _blob->close([this, cb = std::move(cb)](void* arg, int rc) {
        if (!rc && !_closed) {
            _blob->stop();
            _closed = true;
        }
        cb(arg, rc);
    }, arg);
}
}
