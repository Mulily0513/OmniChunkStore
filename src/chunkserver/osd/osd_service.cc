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
#include "pg/types.h"
#include "osd_service.h"
#include "transport/rpc/rpc_controller.h"
#include "runtime/utils.h"
#include "status.h"
#include "observability/tracing.h"

#include <spdk/env.h>

#include <errno.h>

void osd_service::process_immutable_replica(google::protobuf::RpcController*,
    const osd::immutable_replica_request* request, osd::write_reply* response,
    google::protobuf::Closure* done) {
    uint32_t shard = 0;
    if (!_pm->get_pg_shard(request->pool_id(), request->pg_id(), shard)) {
        response->set_state(-EAGAIN); done->Run(); return;
    }
    int rc = _pm->get_shard().invoke_on(shard, [this, request, response, done, shard]() {
        auto instance = _pm->get_immutable_pg(shard, request->pool_id(), request->pg_id());
        if (!instance) { response->set_state(-ENOTSUP); done->Run(); return; }
        instance->replica(request, [instance, response, done](int rc) {
            response->set_state(rc); done->Run();
        });
    });
    if (rc) { response->set_state(rc); done->Run(); }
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
    uint32_t shard_id{};

    if(!_pm->get_pg_shard(pool_id, pg_id, shard_id)){
        SPDK_WARNLOG("not find pg %lu.%lu\n", pool_id, pg_id);
        endpoint.state = err::RAFT_ERR_NOT_FOUND_PG;
        return endpoint;
    }

    if (auto immutable = _pm->get_immutable_pg(shard_id, pool_id, pg_id)) {
        endpoint.state = immutable->status();
        endpoint.leader_id = immutable->primary();
        auto address = _monitor_client->get_osd_addr(endpoint.leader_id, shard_id);
        endpoint.leader_addr = address.first;
        endpoint.leader_port = address.second;
        if (endpoint.state == err::RAFT_ERR_NOT_LEADER) endpoint.state = 0;
        if (address.first.empty() || !address.second) endpoint.state = -EAGAIN;
        return endpoint;
    }
    auto pg = _pm->get_mutable_pg(shard_id, pool_id, pg_id);
    if(!pg){
        SPDK_WARNLOG("not find pg %lu.%lu\n", pool_id, pg_id);
        endpoint.state = err::RAFT_ERR_NOT_FOUND_PG;
        return endpoint;
    }

    endpoint.leader_id = pg.leader_id();
    const auto raft_state = pg.identity_for_diagnostics();
    const auto current_osd_id = _pm->get_current_node_id();
    SPDK_DEBUGLOG(
      osd,
      "resolve pg leader pool=%lu pg=%lu shard=%u current_osd=%d raft_leader=%d raft_state=%d\n",
      pool_id,
      pg_id,
      shard_id,
      current_osd_id,
      endpoint.leader_id,
      raft_state);
    auto leader = _monitor_client->get_osd_addr(endpoint.leader_id, shard_id);
    if(leader.first.empty() || leader.second == 0){
        SPDK_WARNLOG(
          "cannot resolve pg leader pool=%lu pg=%lu shard=%u current_osd=%d raft_leader=%d raft_state=%d addr=%s port=%d\n",
          pool_id,
          pg_id,
          shard_id,
          current_osd_id,
          endpoint.leader_id,
          raft_state,
          leader.first.c_str(),
          leader.second);
        endpoint.state = err::RAFT_ERR_NOT_FOUND_LEADER;
        endpoint.leader_id = -1;
        return endpoint;
    }

    endpoint.state = err::E_SUCCESS;
    endpoint.leader_addr = std::move(leader.first);
    endpoint.leader_port = leader.second;
    return endpoint;
}

void osd_service::process_stat(const uint64_t pool_id,
                               const uint64_t pg_id,
                               const std::string& object_name,
                               stat_complete done,
                               std::string traceparent) {
    auto span = std::make_shared<observability::tracing::Span>(
      observability::tracing::start_server_span("osd.stat", traceparent));
    auto complete = [done = std::move(done), span](const int state, const uint32_t size) mutable {
        span->set_error(state);
        span->end();
        if (done) {
            done(state, size);
        }
    };
    if (object_name.empty()) {
        complete(-EINVAL, 0);
        return;
    }

    uint32_t shard_id{};
    if (!_pm->get_pg_shard(pool_id, pg_id, shard_id)) {
        complete(err::RAFT_ERR_NOT_FOUND_PG, 0);
        return;
    }

    auto done_holder = std::make_shared<stat_complete>(std::move(complete));
    auto dispatch_rc = _pm->get_shard().invoke_on(
      shard_id,
      [this, pool_id, pg_id, object_name, done_holder, shard_id]() mutable {
        auto& done = *done_holder;
        if (auto immutable = _pm->get_immutable_pg(shard_id, pool_id, pg_id)) {
            uint32_t size = 0;
            int rc = immutable->stat(object_name, &size);
            done(rc, size);
            return;
        }
        auto pg = _pm->get_mutable_pg(shard_id, pool_id, pg_id);
        if (!pg) {
            done(err::RAFT_ERR_NOT_FOUND_PG, 0);
            return;
        }
        auto state = pg.request_status();
        if (state != err::E_SUCCESS) {
            done(state, 0);
            return;
        }

        uint32_t size{};
        state = pg.stat(object_name, &size);
        if (state != err::E_SUCCESS) {
            done(state, 0);
            return;
        }
        done(err::E_SUCCESS, size);
      });
    if (dispatch_rc != 0) {
        SPDK_ERRLOG("failed to dispatch stat for pg %lu.%lu to shard %u: rc=%d\n",
                    pool_id, pg_id, shard_id, dispatch_rc);
        (*done_holder)(err::OSD_DOWN, 0);
    }
}

void osd_service::process_stat(google::protobuf::RpcController* controller,
                               const osd::stat_request* request,
                               osd::stat_reply* response,
                               google::protobuf::Closure* done) {
    (void)controller;
    process_stat(
      request->pool_id(),
      request->pg_id(),
      request->object_name(),
      [response, done](const int state, const uint32_t size) {
          response->set_state(state);
          if (state == err::E_SUCCESS) {
              response->set_size(size);
          }
          done->Run();
      },
      request->traceparent());
}

void osd_service::process_list(const uint64_t pool_id,
                               const uint64_t pg_id,
                               const std::string& prefix,
                               const std::string& marker,
                               const uint32_t limit,
                               list_complete done,
                               std::string traceparent) {
    auto span = std::make_shared<observability::tracing::Span>(
      observability::tracing::start_server_span("osd.list", traceparent));
    SPDK_DEBUGLOG(osd,
      "process_list entry pool=%lu pg=%lu prefix=%s marker=%s limit=%u\n",
      pool_id,
      pg_id,
      prefix.c_str(),
      marker.c_str(),
      limit);
    auto complete = [done = std::move(done), span](const int state,
                                                   std::vector<list_entry> entries,
                                                   const bool has_more) mutable {
        span->set_error(state);
        span->end();
        if (done) {
            done(state, std::move(entries), has_more);
        }
    };
    if (limit == 0) {
        complete(-EINVAL, {}, false);
        return;
    }

    uint32_t shard_id{};
    if (!_pm->get_pg_shard(pool_id, pg_id, shard_id)) {
        complete(err::RAFT_ERR_NOT_FOUND_PG, {}, false);
        return;
    }

    auto done_holder = std::make_shared<list_complete>(std::move(complete));
    auto dispatch_rc = _pm->get_shard().invoke_on(
      shard_id,
      [this, pool_id, pg_id, prefix, marker, limit,
       done_holder, shard_id]() mutable {
        auto& done = *done_holder;
        SPDK_DEBUGLOG(osd, "process_list dispatched pool=%lu pg=%lu shard=%u\n", pool_id, pg_id, shard_id);
        if (auto immutable = _pm->get_immutable_pg(shard_id, pool_id, pg_id)) {
            bool more = false;
            std::vector<list_entry> entries;
            int rc = immutable->list(prefix, marker, limit, &entries, &more);
            done(rc, std::move(entries), more);
            return;
        }
        auto pg = _pm->get_mutable_pg(shard_id, pool_id, pg_id);
        if (!pg) {
            done(err::RAFT_ERR_NOT_FOUND_PG, {}, false);
            return;
        }
        auto state = pg.request_status();
        if (state != err::E_SUCCESS) {
            done(state, {}, false);
            return;
        }

        bool has_more = false;
        std::vector<list_entry> objects;
        state = pg.list(prefix, marker, limit, &objects, &has_more);
        if (state != err::E_SUCCESS) {
            done(state, {}, false);
            return;
        }
        SPDK_DEBUGLOG(osd,
          "process_list complete pool=%lu pg=%lu shard=%u entries=%zu has_more=%d\n",
          pool_id,
          pg_id,
          shard_id,
          objects.size(),
          has_more ? 1 : 0);
        done(err::E_SUCCESS, std::move(objects), has_more);
      });
    if (dispatch_rc != 0) {
        SPDK_ERRLOG("failed to dispatch list for pg %lu.%lu to shard %u: rc=%d\n",
                    pool_id, pg_id, shard_id, dispatch_rc);
        (*done_holder)(err::OSD_DOWN, {}, false);
    }
}

void osd_service::process_list(google::protobuf::RpcController* controller,
                               const osd::list_request* request,
                               osd::list_reply* response,
                               google::protobuf::Closure* done) {
    (void)controller;
    SPDK_DEBUGLOG(osd,
      "process_list rpc pool=%lu pg=%lu prefix=%s marker=%s limit=%u\n",
      request->pool_id(),
      request->pg_id(),
      request->prefix().c_str(),
      request->marker().c_str(),
      request->limit());
    process_list(
      request->pool_id(),
      request->pg_id(),
      request->prefix(),
      request->marker(),
      request->limit(),
      [response, done](const int state,
                       std::vector<osd_service::list_entry> entries,
                       const bool has_more) {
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
      },
      request->traceparent());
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
    uint32_t shard_id;

    if(_pm->get_pg_shard(pool_id, pg_id, shard_id)){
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

namespace {

class ring_write_done : public google::protobuf::Closure {
public:
    ring_write_done(std::unique_ptr<osd::write_request> request, google::protobuf::Closure* done)
      : _request(std::move(request))
      , _done(done) {}

    void Run() override {
        _done->Run();
        delete this;
    }

private:
    std::unique_ptr<osd::write_request> _request{};
    google::protobuf::Closure* _done{nullptr};
};

} // namespace

void osd_service::process_ring_write(
  std::unique_ptr<osd::write_request> request,
  osd::write_reply* response,
  google::protobuf::Closure* done) {
    auto pool_id = request->pool_id();
    auto pg_id = request->pg_id();
    uint32_t shard_id;

    if(!_pm->get_pg_shard(pool_id, pg_id, shard_id)){
        SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
        response->set_state(err::RAFT_ERR_NOT_FOUND_PG);
        done->Run();
        return;
    }

    _pm->get_shard().invoke_on(
      shard_id,
      [this, request = std::move(request), response, done, shard_id]() mutable {
        auto pg = _pm->get_mutable_pg(shard_id, request->pool_id(), request->pg_id());
        if(!pg){
            SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
            response->set_state(err::RAFT_ERR_NOT_FOUND_PG);
            done->Run();
            return;
        }
        auto err_num = pg.request_status();
        if(err_num != err::E_SUCCESS){
            SPDK_WARNLOG("hand osd request for pg %lu.%lu in node %d failed: %s\n",
                               request->pool_id(), request->pg_id(), _pm->get_current_node_id(), err::string_status(err_num));
            response->set_state(err_num);
            done->Run();
            return;
        }

        if(!pg.has_state_machine()){
            SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
            response->set_state(err::RAFT_ERR_NOT_FOUND_PG);
            done->Run();
            return;
        }
        auto* request_ptr = request.get();
        auto* ring_done = new ring_write_done(std::move(request), done);
        pg.process(request_ptr, response, ring_done);
      });
}

void osd_service::process_commit_ring_write(
  google::protobuf::RpcController* controller,
  const osd::commit_ring_write_request* request,
  osd::write_reply* response,
  google::protobuf::Closure* done) {
    (void)controller;

    auto queue = _write_rings.get(request->queue_id());
    if (!queue) {
        response->set_state(-ENOENT);
        done->Run();
        return;
    }

    if (request->slot_index() >= queue->buffers().size()) {
        response->set_state(-EINVAL);
        done->Run();
        return;
    }

    auto& slot = queue->buffers()[request->slot_index()];
    if (request->serialized_size() > slot.capacity()) {
        response->set_state(-EMSGSIZE);
        done->Run();
        return;
    }

    auto write_req = std::make_unique<osd::write_request>();
    if (!write_req->ParseFromArray(slot.bytes(), request->serialized_size())) {
        response->set_state(-EBADMSG);
        done->Run();
        return;
    }

    process_ring_write(std::move(write_req), response, done);
}
