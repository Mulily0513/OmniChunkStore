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
#include "observability/tracing.h"
#include "observability/data_statistics.h"
#include "pg/mutable/raftgroup/raft.h"
#include "transport/generated/chunkserver.pb.h"
#include "transport/generated/internal_osd.pb.h"
#include "runtime/utils.h"
#include "error.h"
#include "observability/metrics.h"
#include <errno.h>
#include <algorithm>
#include <concepts>
#include <chrono>

// Write 8 units at a time, i.e. 4K
#define BLOCK_UNITS 8

chunk_state_machine::chunk_state_machine()
: state_machine()
, _object_rw_lock(){
    uint32_t lcore = spdk_env_get_current_core();
    _sockid = spdk_env_get_socket_id(lcore);
}

void chunk_state_machine::apply(std::shared_ptr<raft_entry_t> entry, utils::context *complete){
    if(entry->type() == RAFT_LOGTYPE_WRITE){
        osd::write_cmd write;
        write.ParseFromString(entry->meta());
        const auto& entry_data = entry->data();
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
    }else if(entry->type() == RAFT_LOGTYPE_DELETE){
        osd::delete_cmd del;
        del.ParseFromString(entry->meta());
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


template<class rsp_type>
concept rsp_type_valid = (
       std::is_same_v<rsp_type, osd::write_reply>    ||
       std::is_same_v<rsp_type, osd::read_reply>      ||
       std::is_same_v<rsp_type, osd::delete_reply>
    );

template<class rsp_type>
requires rsp_type_valid<rsp_type>
struct osd_service_complete : public utils::context{
    using type = std::remove_reference_t<std::decay_t<rsp_type>>;

    rsp_type* response;
    google::protobuf::Closure* done;
    chunk_state_machine* stm;
    std::string obj_name;
    uint64_t length;
    std::chrono::steady_clock::time_point started_at;
    std::chrono::steady_clock::time_point raft_submitted_at{};
    bool raft_submitted{false};
    observability::tracing::Span span{};

    osd_service_complete(chunk_state_machine* _stm, std::string _obj_name,
            uint64_t _length, rsp_type* _response, google::protobuf::Closure* _done,
            observability::tracing::Span _span = {})
    : response(_response)
    , done(_done)
    , stm(_stm)
    , obj_name(std::move(_obj_name))
    , length(_length)
    , started_at(std::chrono::steady_clock::now())
    , span(std::move(_span)){}

    void mark_raft_submitted() noexcept {
        raft_submitted_at = std::chrono::steady_clock::now();
        raft_submitted = true;
    }

    void finish(int r) override {
        const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - started_at).count();
        uint64_t suppressed = 0;
        if (elapsed_us >= 10'000 && stm->should_log_slow_request(&suppressed)) {
            const char* operation = "unknown";
            if constexpr (std::is_same_v<type, osd::read_reply>) {
                operation = "read";
            } else if constexpr (std::is_same_v<type, osd::write_reply>) {
                operation = "write";
            } else if constexpr (std::is_same_v<type, osd::delete_reply>) {
                operation = "delete";
            }
            SPDK_WARNLOG(
              "slow osd request operation %s object %s len %lu total_us %ld result %d pg %s suppressed %lu\n",
              operation,
              obj_name.c_str(),
              length,
              elapsed_us,
              r,
              stm->get_pg_name().c_str(),
              suppressed);
        }
        SPDK_DEBUGLOG(osd, "process osd service done.\n");
        if(r != 0){
            SPDK_ERRLOG("process osd service failed: %d\n", r);
            if(std::is_same_v<type, osd::write_reply>){
                stm->unlock(obj_name, object_operation::WRITE);
            }else if(std::is_same_v<type, osd::delete_reply>){
                stm->unlock(obj_name, object_operation::DELETE);
            }
        }
        const char* operation = "unknown";
        if constexpr (std::is_same_v<type, osd::read_reply>) {
            operation = "read";
        } else if constexpr (std::is_same_v<type, osd::write_reply>) {
            operation = "write";
        } else if constexpr (std::is_same_v<type, osd::delete_reply>) {
            operation = "delete";
        }
        observability::observe_request(operation, elapsed_us, length, r);
        if constexpr (std::is_same_v<type, osd::write_reply> ||
                      std::is_same_v<type, osd::delete_reply>) {
            // Raft commit latency is recorded at the majority-commit point.
            // This request-level stage measures the complete wait from
            // submission through apply and is intentionally kept separate.
            if (raft_submitted) {
                const auto raft_wait_us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - raft_submitted_at).count();
                observability::observe_stage(operation, "raft_wait", raft_wait_us, r);
            }
        }

        if(std::is_same_v<type, osd::read_reply>){
            stm->unlock(obj_name, object_operation::READ);
            if(r == 0 && stm->raft_is_leader())
                g_data_statistics->add_data(observability::io_operation::read, stm->get_pg_name(), length);
        } else if(std::is_same_v<type, osd::write_reply>){
            if(r == 0 && stm->raft_is_leader())
                g_data_statistics->add_data(observability::io_operation::write, stm->get_pg_name(), length);
        }
        response->set_state(r);
        span.set_error(r);
        span.end();
        done->Run();
    }
};

using lock_complete_func = std::function<void ()>;

struct lock_complete : public utils::context{
    lock_complete_func func;
    const char* operation;
    std::chrono::steady_clock::time_point started_at;
    lock_complete(const char* _operation, lock_complete_func&& _func)
    : func(std::move(_func))
    , operation(_operation)
    , started_at(std::chrono::steady_clock::now()) {}

    void finish(int r) override {
        observability::observe_stage(operation, "object_lock",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started_at).count(), r);
        func();
    }
};

void chunk_state_machine::write_and_wait(
            const osd::write_request* request,
            osd::write_reply* response,
            google::protobuf::Closure* done){

    // A single object is the unit exposed by the MVP Chunk API.  Reject an
    // invalid range before appending it to Raft; silently truncating it in the
    // local store would make the write appear successful while losing data.
    if (request->object_name().empty() ||
        request->offset() > object_store::blob_size ||
        request->data().size() > object_store::blob_size - request->offset()) {
        response->set_state(-EINVAL);
        done->Run();
        return;
    }

    osd_service_complete<osd::write_reply> *write_complete =
      new osd_service_complete<osd::write_reply>(this, request->object_name(),
        request->data().size(), response, done,
        observability::tracing::start_server_span("osd.write", request->traceparent()));

    auto write_func = [this, request, write_complete](){
        const auto proposal_started_at = std::chrono::steady_clock::now();
        osd::write_cmd cmd;
        cmd.set_object_name(request->object_name());
        cmd.set_offset(request->offset());
        cmd.set_data_size(request->data().size());
        std::string buf;
        cmd.SerializeToString(&buf);
        observability::observe_stage(
          "write", "proposal_metadata_encode",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - proposal_started_at).count(),
          0);

        SPDK_DEBUGLOG(osd, "process write_request , pg %lu.%lu object_name %s offset %lu len %lu\n",
                     request->pool_id(), request->pg_id(), request->object_name().c_str(), request->offset(),
                     request->data().size());

        auto entry_ptr = std::make_shared<raft_entry_t>();
        entry_ptr->set_type(RAFT_LOGTYPE_WRITE);
        entry_ptr->set_meta(std::move(buf));
        const auto payload_copy_started_at = std::chrono::steady_clock::now();
        entry_ptr->set_data(std::move(request->data()));
        observability::observe_stage(
          "write", "proposal_payload_copy",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - payload_copy_started_at).count(),
          0);
        observability::observe_stage(
          "write", "proposal_encode",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - proposal_started_at).count(),
          0);

        write_complete->mark_raft_submitted();
        get_raft()->raft_write_entry(entry_ptr, write_complete);
    };

    lock_complete *complete = new lock_complete("write", std::move(write_func));
    _object_rw_lock.lock(request->object_name(), object_operation::WRITE, complete);
}

struct read_obj_ctx{
    chunk_state_machine* machine;
    char* buf;
    utils::context *complete;
    osd::read_reply* response;
    uint64_t size;
    std::chrono::steady_clock::time_point started_at;
};

void read_obj_done(void *arg, int obj_errno){
    read_obj_ctx * ctx = (read_obj_ctx *)arg;
    observability::observe_stage(
      "read", "localstore", std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - ctx->started_at).count(), obj_errno);
    if(obj_errno == 0){
        ctx->response->set_data(ctx->buf, ctx->size);
    }
    ctx->complete->complete(obj_errno);
    auto* machine = ctx->machine;
    spdk_free(ctx->buf);
    delete ctx;
    machine->finish_read();
}

void chunk_state_machine::read_and_wait(
            const osd::read_request* request,
            osd::read_reply* response,
            google::protobuf::Closure* done){

    if (request->object_name().empty() ||
        request->offset() > object_store::blob_size ||
        request->length() > object_store::blob_size - request->offset()) {
        response->set_state(-EINVAL);
        done->Run();
        return;
    }

    osd_service_complete<osd::read_reply> *read_complete =
      new osd_service_complete<osd::read_reply>(this, request->object_name(),
        request->length(), response, done,
        observability::tracing::start_server_span("osd.read", request->traceparent()));

    auto read_func = [this, request, response, read_complete](){
        //Whether to need to wait until first commit applied in the new term？ todo

        if (auto rc = raft_state_to_errno(get_raft()->raft_get_op_state()); rc) {
            read_complete->complete(rc);
            return;
        }
        if(!linearization()){
            SPDK_DEBUGLOG(osd, "!linearization\n");
            read_complete->complete(err::PG_NOT_LEADER);
            return;
        }

        const auto size_lookup_started_at = std::chrono::steady_clock::now();
        uint32_t object_size{};
        const bool object_exists = stat_obj(request->object_name(), &object_size);
        observability::observe_stage(
          "read", "object_size_lookup",
          std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - size_lookup_started_at).count(),
          object_exists ? 0 : -ENOENT);
        if (!object_exists) {
            read_complete->complete(-ENOENT);
            return;
        }

        // ReadAt follows normal object-storage EOF semantics.  The local
        // store owns fixed-size blobs, but the object has a smaller logical
        // size, especially when an upper layer stores compressed data.  Clip
        // the request before allocating/reading so the RPC response contains
        // only the bytes that belong to the object instead of zero-filled
        // tail data that would corrupt compressed payloads.
        if (request->offset() >= object_size) {
            read_complete->length = 0;
            read_complete->complete(0);
            return;
        }
        const uint64_t length = std::min<uint64_t>(
          request->length(), static_cast<uint64_t>(object_size) - request->offset());
        read_complete->length = length;

        SPDK_DEBUGLOG(osd, "process read_request , pool %lu pg %lu object_name %s offset %lu len %lu\n",
                     request->pool_id(), request->pg_id(), request->object_name().c_str(), request->offset(),
                     length);

        uint64_t len = utils::align_up<uint64_t>(length, 512 * BLOCK_UNITS);
        // Blobstore overwrites the complete aligned read range.  For an
        // unaligned read it fills its own aligned DMA buffer and then copies
        // exactly request->length into this buffer.  Zeroing this response
        // buffer first only adds a full-size memset to every read.
        char* buf = (char*)spdk_malloc(len, 0x1000, NULL, _sockid, SPDK_MALLOC_DMA);
        if (!buf && length) return read_complete->complete(-ENOMEM);
        read_obj_ctx* ctx = new read_obj_ctx{
          this, buf, read_complete, response, length, std::chrono::steady_clock::now()};
        ++_reads_in_progress;

        _store.read(request->object_name(), request->offset(), buf, length, read_obj_done, ctx);
    };

    lock_complete *complete = new lock_complete("read", std::move(read_func));
    _object_rw_lock.lock(request->object_name(), object_operation::READ, complete);
}

void chunk_state_machine::delete_and_wait(
            const osd::delete_request* request,
            osd::delete_reply* response,
            google::protobuf::Closure* done){
    osd_service_complete<osd::delete_reply> *delete_complete =
      new osd_service_complete<osd::delete_reply>(this, request->object_name(), 0,
        response, done,
        observability::tracing::start_server_span("osd.delete", request->traceparent()));

    auto delete_func = [this, request, delete_complete](){
        osd::delete_cmd cmd;
        cmd.set_object_name(request->object_name());
        std::string buf;
        cmd.SerializeToString(&buf);

        SPDK_DEBUGLOG(osd, "process delete_request , pool %lu pg %lu object_name %s \n",
                     request->pool_id(), request->pg_id(), request->object_name().c_str());

        auto entry_ptr = std::make_shared<raft_entry_t>();
        entry_ptr->set_type(RAFT_LOGTYPE_DELETE);
        entry_ptr->set_meta(std::move(buf));

        delete_complete->mark_raft_submitted();
        get_raft()->raft_write_entry(entry_ptr, delete_complete);
    };

    lock_complete *complete = new lock_complete("delete", std::move(delete_func));
    _object_rw_lock.lock(request->object_name(), object_operation::DELETE, complete);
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
