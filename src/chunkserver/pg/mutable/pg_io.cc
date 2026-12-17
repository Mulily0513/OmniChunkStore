#include "pg/mutable/pg.h"
#include "pg/mutable/chunk_state_machine.h"
#include "pg/mutable/raftgroup/raft.h"
#include "runtime/observability/client_io.h"
#include "pg_metrics.h"
#include "runtime/observability/io_metrics.h"
#include "runtime/observability/metric_handles.h"

#include <prometheus/counter.h>
#include <prometheus/histogram.h>
#include <prometheus/registry.h>
#include "runtime/observability/tracing.h"
#include "error.h"

namespace {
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
    std::shared_ptr<chunk_state_machine> stm;
    std::weak_ptr<raft_server_t> raft;
    std::string obj_name;
    uint64_t length;
    std::chrono::steady_clock::time_point started_at;
    std::chrono::steady_clock::time_point raft_submitted_at{};
    bool raft_submitted{false};
    observability::tracing::Span span{};

    osd_service_complete(std::shared_ptr<chunk_state_machine> machine,
            std::weak_ptr<raft_server_t> driver, std::string _obj_name,
            uint64_t _length, rsp_type* _response, google::protobuf::Closure* _done,
            observability::tracing::Span _span = {})
    : response(_response)
    , done(_done)
    , stm(std::move(machine))
    , raft(std::move(driver))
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
        observability::observe_pg_request(operation, elapsed_us, length, r);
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

        auto leader = raft.lock();
        if constexpr (std::is_same_v<type, osd::read_reply>) {
            stm->unlock(obj_name, object_operation::READ);
            if (r == 0 && leader && leader->raft_is_leader()) {
                ++observability::shard_client_io.read_ios;
                observability::shard_client_io.read_bytes += length;
            }
        } else if constexpr (std::is_same_v<type, osd::write_reply>) {
            if (r == 0 && leader && leader->raft_is_leader()) {
                ++observability::shard_client_io.write_ios;
                observability::shard_client_io.write_bytes += length;
            }
        }
        response->set_state(r);
        if constexpr (!std::is_same_v<type, osd::read_reply>) {
            if (r == err::PG_NOT_LEADER && response->not_admitted() && leader) {
                auto* hint = response->mutable_leader();
                hint->set_osd_id(leader->raft_get_current_leader());
                hint->set_term(leader->raft_get_current_term());
            }
        }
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

}

void mutable_pg::process(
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
      new osd_service_complete<osd::write_reply>(_machine, _raft, request->object_name(),
        request->data().size(), response, done,
        observability::tracing::start_server_span("osd.write", request->traceparent()));

    auto write_func = [raft = std::weak_ptr{_raft}, request, response, write_complete](){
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

        auto entry_ptr = std::make_shared<raft::entry>();
        entry_ptr->type = RAFT_LOGTYPE_WRITE;
        entry_ptr->metadata = std::move(buf);
        const auto payload_copy_started_at = std::chrono::steady_clock::now();
        entry_ptr->payload = request->data();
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
        response->set_not_admitted(true);
        if (auto leader = raft.lock()) {
            if (leader->raft_write_entry(std::move(entry_ptr), write_complete) == 0)
                response->set_not_admitted(false);
        } else
            write_complete->complete(err::PG_SHUTDOWN);
    };

    lock_complete *complete = new lock_complete("write", std::move(write_func));
    _machine->lock(request->object_name(), object_operation::WRITE, complete);
}

void mutable_pg::process(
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
      new osd_service_complete<osd::read_reply>(_machine, _raft, request->object_name(),
        request->length(), response, done,
        observability::tracing::start_server_span("osd.read", request->traceparent()));

    auto read_func = [raft = std::weak_ptr{_raft}, request, response, read_complete](){
        auto leader = raft.lock();
        const auto status = leader ? raft_state_to_errno(leader->raft_get_op_state()) : err::PG_SHUTDOWN;
        if (status || !leader->is_lease_valid()) {
            read_complete->complete(status ? status : err::PG_NOT_LEADER);
            return;
        }
        read_complete->stm->read_obj(request->object_name(), request->offset(), read_complete->length,
                                     *response->mutable_data(), read_complete);
    };

    auto* complete = new lock_complete("read", std::move(read_func));
    _machine->lock(request->object_name(), object_operation::READ, complete);
}

void mutable_pg::process(
            const osd::delete_request* request,
            osd::delete_reply* response,
            google::protobuf::Closure* done){
    osd_service_complete<osd::delete_reply> *delete_complete =
      new osd_service_complete<osd::delete_reply>(_machine, _raft, request->object_name(), 0,
        response, done,
        observability::tracing::start_server_span("osd.delete", request->traceparent()));

    auto delete_func = [raft = std::weak_ptr{_raft}, request, response, delete_complete](){
        osd::delete_cmd cmd;
        cmd.set_object_name(request->object_name());
        std::string buf;
        cmd.SerializeToString(&buf);

        SPDK_DEBUGLOG(osd, "process delete_request , pool %lu pg %lu object_name %s \n",
                     request->pool_id(), request->pg_id(), request->object_name().c_str());

        auto entry_ptr = std::make_shared<raft::entry>();
        entry_ptr->type = RAFT_LOGTYPE_DELETE;
        entry_ptr->metadata = std::move(buf);

        delete_complete->mark_raft_submitted();
        response->set_not_admitted(true);
        if (auto leader = raft.lock()) {
            if (leader->raft_write_entry(std::move(entry_ptr), delete_complete) == 0)
                response->set_not_admitted(false);
        } else
            delete_complete->complete(err::PG_SHUTDOWN);
    };

    lock_complete *complete = new lock_complete("delete", std::move(delete_func));
    _machine->lock(request->object_name(), object_operation::DELETE, complete);
}

namespace observability {
namespace {

struct pg_request_metrics {
    explicit pg_request_metrics(prometheus::Registry& registry)
      : requests(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_requests_total")
          .Help("ChunkServer requests completed.")
          .Register(registry))
      , duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_request_duration_seconds")
          .Help("ChunkServer request duration in seconds.")
          .Register(registry))
      , bytes(&prometheus::BuildCounter()
          .Name("omnistore_chunkserver_bytes_total")
          .Help("Bytes handled by ChunkServer requests.")
          .Register(registry)) {}

    prometheus::Family<prometheus::Counter>* requests;
    prometheus::Family<prometheus::Histogram>* duration;
    prometheus::Family<prometheus::Counter>* bytes;
    using operation_key = std::tuple<std::string, bool>;
    metric_handles<operation_key, prometheus::Counter> request_handles;
    metric_handles<std::string, prometheus::Histogram> duration_handles;
    metric_handles<std::string, prometheus::Counter> byte_handles;
};

std::unique_ptr<pg_request_metrics> pg_requests;

const prometheus::Histogram::BucketBoundaries k_duration_buckets{
  0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0,
};

} // namespace

void start_pg_request_metrics(prometheus::Registry& registry) {
    pg_requests = std::make_unique<pg_request_metrics>(registry);
}

void stop_pg_request_metrics() noexcept {
    pg_requests.reset();
}

void observe_pg_request(const char* operation,
                              const uint64_t elapsed_us,
                              const uint64_t bytes,
                              const int result) noexcept {
    if (!pg_requests || !operation) {
        return;
    }
    try {
        const std::string_view operation_name(operation);
        pg_requests->request_handles.get(std::tuple{operation_name, result != 0}, [&]() -> auto& {
            return pg_requests->requests->Add({{"operation", operation}, {"result", result == 0 ? "ok" : "error"}});
        }).Increment();
        pg_requests->duration_handles.get(operation_name, [&]() -> auto& {
            return pg_requests->duration->Add({{"operation", operation}}, k_duration_buckets);
        }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
        if (bytes > 0) {
            pg_requests->byte_handles.get(operation_name, [&]() -> auto& {
                return pg_requests->bytes->Add({{"operation", operation}});
            }).Increment(static_cast<double>(bytes));
        }
    } catch (...) {
        // Metrics must never change the success or failure of a storage RPC.
    }
}

} // namespace observability
