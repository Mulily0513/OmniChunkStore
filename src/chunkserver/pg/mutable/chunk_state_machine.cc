/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include "pg/mutable/chunk_state_machine.h"
#include "localstore/storage_manager.h"
#include "transport/generated/internal_osd.pb.h"
#include "runtime/utils.h"
#include "error.h"
#include "pg/mutable/raftgroup/raft_entry.h"
#include "runtime/observability/io_metrics.h"
#include <errno.h>
#include <algorithm>
#include <chrono>

// Write 8 units at a time, i.e. 4K
#define BLOCK_UNITS 8

chunk_state_machine::chunk_state_machine()
: _store(storage_manager::open_object_store(core_sharded::get_core_sharded().this_shard_id()))
, _object_rw_lock(){
    uint32_t lcore = spdk_env_get_current_core();
    _sockid = spdk_env_get_socket_id(lcore);
}

void chunk_state_machine::apply(std::shared_ptr<const raft::entry> entry, state_machine_apply *complete){
    if(entry->type == RAFT_LOGTYPE_WRITE){
        osd::write_cmd write;
        write.ParseFromString(entry->metadata);
        const auto& entry_data = entry->payload;
        // Raft persists payloads in 4 KiB units. Restore the logical length
        // recorded in the write command before applying the object mutation.
        // A zero value is kept as the backward-compatible default for old log
        // entries that did not carry this field.
        const auto length = write.data_size() > 0 && write.data_size() < entry_data.size()
          ? static_cast<uint64_t>(write.data_size())
          : static_cast<uint64_t>(entry_data.size());
        // Do not copy the Raft payload into a temporary std::string here. The
        // local store must make one DMA copy before the asynchronous I/O, but
        // this path does not need a second heap allocation/copy.
        write_obj(write.object_name(), write.offset(), entry_data.data(), length, complete);
    }else if(entry->type == RAFT_LOGTYPE_DELETE){
        osd::delete_cmd del;
        del.ParseFromString(entry->metadata);
        delete_obj(del.object_name(), complete);
    }else{
        complete->complete(err::E_SUCCESS);
    }
}

struct write_obj_ctx{
    chunk_state_machine* stm;
    std::string obj_name;
    uint64_t offset;
    uint64_t length;
    char* buf;
    utils::context *complete;
    std::chrono::steady_clock::time_point started_at;
};

void write_obj_done(void *arg, int obj_errno){
    write_obj_ctx * ctx = (write_obj_ctx *)arg;
    observability::observe_stage(
      "write", "localstore", std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - ctx->started_at).count(), obj_errno);
    SPDK_DEBUGLOG(osd, "write obj %s pg: %s done in core: %u\n",
        ctx->obj_name.c_str(), ctx->stm->get_pg_name().c_str(),
        core_sharded::get_core_sharded().this_shard_id());
    ctx->stm->unlock(ctx->obj_name, object_operation::WRITE);
    if (obj_errno == 0) {
        ctx->stm->update_object_size(ctx->obj_name, ctx->offset + ctx->length);
    }
    ctx->complete->complete(obj_errno);
    spdk_free(ctx->buf);
    delete ctx;
}

struct delete_obj_ctx{
    chunk_state_machine* stm;
    std::string obj_name;
    utils::context *complete;
    std::chrono::steady_clock::time_point started_at;
};

void delete_obj_done(void *arg, int obj_errno){
    delete_obj_ctx * ctx = (delete_obj_ctx *)arg;
    observability::observe_stage(
      "delete", "localstore", std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - ctx->started_at).count(), obj_errno);
    SPDK_DEBUGLOG(osd, "delete obj %s pg: %s done in core: %u\n",
        ctx->obj_name.c_str(), ctx->stm->get_pg_name().c_str(),
        core_sharded::get_core_sharded().this_shard_id());
    ctx->stm->unlock(ctx->obj_name, object_operation::DELETE);
    ctx->complete->complete(obj_errno);
    delete ctx;
}

void chunk_state_machine::write_obj(const std::string& obj_name, uint64_t offset,
                        const char* data, uint64_t length,
                        utils::context *complete){
    uint64_t len = utils::align_up<uint64_t>(length, 512 * BLOCK_UNITS);
    const auto buffer_prepare_started_at = std::chrono::steady_clock::now();
    // The buffer is completely overwritten by the request (or by the
    // read-modify-write path in object_store).  Zeroing a 4 MiB DMA buffer
    // before every write only adds CPU work to the hot path.
    char* buf = (char*)spdk_malloc(len, 0x1000, NULL, _sockid, SPDK_MALLOC_DMA);
    if (length != 0) {
        memcpy(buf, data, length);
    }
    observability::observe_stage(
      "write", "buffer_prepare",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - buffer_prepare_started_at).count(),
      0);
    write_obj_ctx * ctx = new write_obj_ctx{
      this, obj_name, offset, length, buf, complete, std::chrono::steady_clock::now()};
    SPDK_DEBUGLOG(osd, "write obj %s xattr type: %u pg: %s in core: %u\n",
        obj_name.c_str(), (uint32_t)blob_type::object, get_pg_name().c_str(),
        core_sharded::get_core_sharded().this_shard_id());
    _store.write(obj_name, offset, buf, length, write_obj_done, ctx);
}

void chunk_state_machine::delete_obj(const std::string& obj_name, utils::context *complete){
    delete_obj_ctx * ctx = new delete_obj_ctx{
      this, obj_name, complete, std::chrono::steady_clock::now()};
    _store.delete_object(obj_name, delete_obj_done, ctx);
}


struct read_obj_ctx{
    std::shared_ptr<chunk_state_machine> machine;
    char* buf;
    utils::context *complete;
    std::string& output;
    uint64_t size;
    std::chrono::steady_clock::time_point started_at;
};

void read_obj_done(void *arg, int obj_errno){
    read_obj_ctx * ctx = (read_obj_ctx *)arg;
    observability::observe_stage(
      "read", "localstore", std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - ctx->started_at).count(), obj_errno);
    if(obj_errno == 0){
        ctx->output.assign(ctx->buf, ctx->size);
    }
    ctx->complete->complete(obj_errno);
    auto machine = std::move(ctx->machine);
    spdk_free(ctx->buf);
    delete ctx;
    machine->finish_read();
}

void chunk_state_machine::read_obj(const std::string& object_name, uint64_t offset,
                                   uint64_t& length, std::string& output, utils::context* complete) {
    const auto size_lookup_started_at = std::chrono::steady_clock::now();
    uint32_t object_size{};
    const bool object_exists = stat_obj(object_name, &object_size);
    observability::observe_stage(
      "read", "object_size_lookup",
      std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - size_lookup_started_at).count(),
      object_exists ? 0 : -ENOENT);
    if (!object_exists) {
        complete->complete(-ENOENT);
        return;
    }

    // ReadAt follows normal object-storage EOF semantics.  The local
    // store owns fixed-size blobs, but the object has a smaller logical
    // size, especially when an upper layer stores compressed data.  Clip
    // the request before allocating/reading so the RPC response contains
    // only the bytes that belong to the object instead of zero-filled
    // tail data that would corrupt compressed payloads.
    if (offset >= object_size) {
        length = 0;
        complete->complete(0);
        return;
    }
    length = std::min<uint64_t>(
      length, static_cast<uint64_t>(object_size) - offset);

    uint64_t len = utils::align_up<uint64_t>(length, 512 * BLOCK_UNITS);
    // Blobstore overwrites the complete aligned read range.  For an
    // unaligned read it fills its own aligned DMA buffer and then copies
    // exactly request->length into this buffer.  Zeroing this response
    // buffer first only adds a full-size memset to every read.
    char* buf = (char*)spdk_malloc(len, 0x1000, NULL, _sockid, SPDK_MALLOC_DMA);
    if (!buf && length) return complete->complete(-ENOMEM);
    read_obj_ctx* ctx = new read_obj_ctx{
      shared_from_this(), buf, complete, output, length, std::chrono::steady_clock::now()};
    ++_reads_in_progress;

    _store.read(object_name, offset, buf, length, read_obj_done, ctx);
}

void chunk_state_machine::destroy_objects(object_complete cb_fn, void* arg) {
    if (!_reads_in_progress) return _store.destroy(std::move(cb_fn), arg);
    _reads_drained = [this, cb_fn = std::move(cb_fn), arg]() mutable {
        _store.destroy(std::move(cb_fn), arg);
    };
}

void chunk_state_machine::finish_read() {
    if (--_reads_in_progress == 0 && _reads_drained) {
        auto done = std::exchange(_reads_drained, {});
        done();
    }
}

void chunk_state_machine::create_snapshot(stm_complete done, void* arg)
{
    _snapshot = std::make_unique<object_recovery>(&_store);
    _snapshot->recovery_create({{"type", blob_type::object}, {"pg", _pg_name}},
      [this, done = std::move(done)](void* data, int rc) {
          if (!rc)
              _snapshot->iter_start();
          done(data, rc);
      }, arg);
}

void chunk_state_machine::delete_snapshot(stm_complete done, void* arg)
{
    _snapshot->recovery_delete([this, done = std::move(done)](void* data, int rc) {
        _snapshot.reset();
        done(data, rc);
    }, arg);
}

std::vector<std::string> chunk_state_machine::snapshot_names(size_t limit) const
{
    return _snapshot->recovery_get_obj_names(_snapshot->get_iter_idx(), limit);
}

const std::string* chunk_state_machine::next_snapshot_name() const
{
    return _snapshot && !_snapshot->iter_is_end() ? &_snapshot->get_iter_name(_snapshot->get_iter_idx()) : nullptr;
}

uint32_t chunk_state_machine::next_snapshot_size() const
{
    return _snapshot->get_iter_size(_snapshot->get_iter_idx());
}

void chunk_state_machine::read_snapshot_next(char* buffer, stm_complete done, void* arg)
{
    _snapshot->recovery_read_iter_next(std::move(done), buffer, arg);
}

void chunk_state_machine::read_snapshot_object(const std::string& name, char* buffer, size_t size,
                                               uint32_t* logical_size, stm_complete done, void* arg)
{
    if (!_store.stat_size(name, logical_size))
        return done(arg, -ENOENT);
    _store.read(name, 0, buffer, size, std::move(done), arg);
}

void chunk_state_machine::install_snapshot_object(const std::string& name, char* buffer, uint32_t logical_size,
                                                  stm_complete done, void* arg)
{
    _store.install_snapshot(name, buffer, logical_size, std::move(done), arg);
}
