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
#include "osd_service.h"
#include "service/monitor_client.h"
#include "transport/rpc/rpc_controller.h"
#include "error.h"
#include "observability/tracing.h"

#include <cerrno>

void osd_service::process_immutable_replica(google::protobuf::RpcController*,
    const osd::immutable_replica_request* request, osd::write_reply* response,
    google::protobuf::Closure* done) {
    _pm->process(request, response, done);
}

void osd_service::process_rpc_bench(google::protobuf::RpcController *controller,
                                    const osd::bench_request *request,
                                    osd::bench_response *response,
                                    google::protobuf::Closure *done)
{
    response->set_resp(request->req());
    done->Run();
}

osd_service::leader_endpoint osd_service::resolve_pg_leader(
  const uint64_t pool_id,
  const uint64_t pg_id) const {
    leader_endpoint endpoint{};
    const auto location = _pm->locate_leader(pool_id, pg_id);
    endpoint.state = location.state;
    endpoint.leader_id = location.id;
    if (location.id == -1 && !location.retry_missing_address && location.state != 0) {
        return endpoint;
    }

    auto address = _monitor_client->get_osd_addr(location.id, location.shard);
    if (address.first.empty() || !address.second) {
        endpoint.state = location.retry_missing_address ? -EAGAIN : err::PG_LEADER_UNAVAILABLE;
        if (!location.retry_missing_address) endpoint.leader_id = -1;
        return endpoint;
    }
    endpoint.leader_addr = std::move(address.first);
    endpoint.leader_port = address.second;
    return endpoint;
}

void osd_service::process_stat(google::protobuf::RpcController*,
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
    _pm->stat(request->pool_id(), request->pg_id(), request->object_name(), std::move(complete));
}

void osd_service::process_list(google::protobuf::RpcController*,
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
              request->limit(), std::move(complete));
}

void osd_service::get_leader(google::protobuf::RpcController* controller,
                             const osd::get_leader_request* request,
                             osd::get_leader_reply* response,
                             google::protobuf::Closure* done) {
    (void)controller;
    auto leader = resolve_pg_leader(request->pool_id(), request->pg_id());
    response->set_state(leader.state);
    if (leader.state == err::E_SUCCESS) {
        response->set_leader_id(leader.leader_id);
        response->set_leader_addr(leader.leader_addr);
        response->set_leader_port(leader.leader_port);
    }
    done->Run();
}

void osd_service::process_get_leader(google::protobuf::RpcController* controller,
            const osd::pg_leader_request* request,
            osd::pg_leader_response* response,
            google::protobuf::Closure* done){
    SPDK_DEBUGLOG(osd, "recv pg_leader_request, get the leader of pg %lu.%lu\n", request->pool_id(), request->pg_id());
    auto leader = resolve_pg_leader(request->pool_id(), request->pg_id());
    response->set_state(leader.state);
    if(leader.state == err::E_SUCCESS){
        response->set_leader_id(leader.leader_id);
        response->set_leader_addr(leader.leader_addr);
        response->set_leader_port(leader.leader_port);
    }
    done->Run();
}

void osd_service::process_create_pg(google::protobuf::RpcController *controller,
            const osd::create_pg_request *request,
            osd::create_pg_response *response,
            google::protobuf::Closure *done){
    auto pool_id = request->pool_id();
    auto pg_id = request->pg_id();
    auto pool_version = request->vision_id();

    if (_pm->contains(pool_id, pg_id)) {
        SPDK_INFOLOG(osd, "pg %lu.%lu already exist\n", pool_id, pg_id);
        response->set_state(err::E_SUCCESS);
        done->Run();
        return;
    }else{
        std::vector<pg::osd_info_t> osds;
        SPDK_INFOLOG(osd, "create pg %lu.%lu\n", pool_id, pg_id);
        auto new_pg_done = [this, response, done](void *arg, int perrno){
            response->set_state(perrno);
            done->Run();
        };
        _pm->create_partition(pool_id, pg_id, 0, std::move(osds), pool_version, std::move(new_pg_done), nullptr);
    }
}

void osd_service::process_acquire_write_ring(
  google::protobuf::RpcController* controller,
  const osd::acquire_write_ring_request* request,
  osd::acquire_write_ring_response* response,
  google::protobuf::Closure* done) {
    auto* rdma_ctrl = dynamic_cast<msg::rdma::rpc_controller*>(controller);
    if (!rdma_ctrl || !rdma_ctrl->pd()) {
        response->set_state(-EINVAL);
        done->Run();
        return;
    }

    auto slot_count = request->slot_count() == 0 ? 16 : request->slot_count();
    auto slot_size = request->slot_size() == 0 ? 256 * 1024 : request->slot_size();
    auto lease_us = request->lease_us() == 0 ? 30ULL * 1000ULL * 1000ULL : request->lease_us();
    auto queue = _write_rings.acquire(
      rdma_ctrl->pd(),
      rdma_ctrl->peer_address(),
      slot_count,
      slot_size,
      lease_us);
    if (!queue) {
        response->set_state(-ENOMEM);
        done->Run();
        return;
    }

    response->set_state(err::E_SUCCESS);
    response->set_queue_id(queue->id());
    response->set_lease_us(lease_us);
    for (uint32_t i = 0; i < queue->buffers().size(); ++i) {
        auto* slot = response->add_slots();
        slot->set_slot_index(i);
        slot->set_remote_addr(queue->buffers()[i].remote_address());
        slot->set_remote_key(queue->buffers()[i].remote_key());
        slot->set_slot_size(queue->buffers()[i].capacity());
    }
    done->Run();
}

void osd_service::process_commit_ring_write(
  google::protobuf::RpcController* controller,
  const osd::commit_ring_write_request* request,
  osd::write_reply* response,
  google::protobuf::Closure* done) {
    (void)controller;

    auto write_req = std::make_unique<osd::write_request>();
    const auto rc = _write_rings.parse_slot(
      request->queue_id(), request->slot_index(), request->serialized_size(), *write_req);
    if (rc != 0) {
        response->set_state(rc);
        done->Run();
        return;
    }

    _pm->process(std::move(write_req), response, done);
}
