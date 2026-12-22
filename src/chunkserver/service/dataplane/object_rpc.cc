#include "service/dataplane/dataplane.h"
#include "pg/manager.h"
#include "error.h"
#include "runtime/observability/tracing.h"

#include <cerrno>

void dataplane::lookup_leader(google::protobuf::RpcController*, const osd::lookup_leader_request* request,
                              osd::lookup_leader_reply* response, google::protobuf::Closure* done) {
    _pm->lookup_leader(request->pool_id(), request->pg_id(), *response);
    done->Run();
}

void dataplane::process_write(google::protobuf::RpcController *controller,
                       const osd::write_request *request,
                       osd::write_reply *response,
                       google::protobuf::Closure *done)
    {
        _pm->process(request, response, done);
    }

void dataplane::process_read(google::protobuf::RpcController *controller,
                      const osd::read_request *request,
                      osd::read_reply *response,
                      google::protobuf::Closure *done)
    {
        _pm->process(request, response, done, controller);
    }

void dataplane::process_delete(google::protobuf::RpcController *controller,
                        const osd::delete_request *request,
                        osd::delete_reply *response,
                        google::protobuf::Closure *done)
    {
        _pm->process(request, response, done);
    }

void dataplane::process_immutable_replica(google::protobuf::RpcController*,
    const osd::immutable_replica_request* request, osd::write_reply* response,
    google::protobuf::Closure* done) {
    _pm->process(request, response, done);
}

void dataplane::process_native_chunk(google::protobuf::RpcController* controller,
    const osd::native_chunk_request* request, osd::native_chunk_reply* response,
    google::protobuf::Closure* done) {
    _pm->process(request, response, done, controller);
}

void dataplane::process_stat(google::protobuf::RpcController*,
                               const osd::stat_request* request,
                               osd::stat_reply* response,
                               google::protobuf::Closure* done) {
    auto span = std::make_shared<observability::tracing::Span>(
      observability::tracing::start_server_span("osd.stat", request->traceparent()));
    auto complete = [response, done, span = std::move(span)](int state, uint32_t size) {
        span->set_error(state);
        span->end();
        response->set_state(state);
        if (state == err::E_SUCCESS) response->set_size(size);
        done->Run();
    };
    if (request->object_name().empty()) {
        complete(-EINVAL, 0);
        return;
    }
    _pm->stat(request->pool_id(), request->pg_id(), request->object_name(), request->immutable_epoch(), std::move(complete));
}

void dataplane::process_list(google::protobuf::RpcController*,
                               const osd::list_request* request,
                               osd::list_reply* response,
                               google::protobuf::Closure* done) {
    auto span = std::make_shared<observability::tracing::Span>(
      observability::tracing::start_server_span("osd.list", request->traceparent()));
    auto complete = [response, done, span = std::move(span)](
                      int state, std::vector<pg_manager::list_entry> entries, bool has_more) {
        span->set_error(state);
        span->end();
        response->set_state(state);
        if (state == err::E_SUCCESS) {
            response->set_has_more(has_more);
            for (const auto& entry : entries) {
                auto* item = response->add_entries();
                item->set_object_name(entry.object_name);
                item->set_size(entry.size);
            }
        }
        done->Run();
    };
    if (request->limit() == 0) {
        complete(-EINVAL, {}, false);
        return;
    }
    _pm->list(request->pool_id(), request->pg_id(), request->prefix(), request->marker(),
              request->limit(), request->immutable_epoch(), std::move(complete));
}
