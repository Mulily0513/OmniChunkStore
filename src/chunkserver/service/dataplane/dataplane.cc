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
#include "service/dataplane/dataplane.h"
#include "service/controlplane/controlplane.h"
#include "error.h"
#include "pg/manager.h"
#include "transport/rpc/server.h"
#include "runtime/observability/tracing.h"

#include <cerrno>

void dataplane::append_entries(google::protobuf::RpcController*, const msg_appendentries_t* request,
              msg_appendentries_response_t* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::vote(google::protobuf::RpcController*, const msg_requestvote_t* request,
              msg_requestvote_response_t* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::snapshot_check(google::protobuf::RpcController*, const snapshot_check_request* request,
              snapshot_check_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::install_snapshot(google::protobuf::RpcController*, const installsnapshot_request* request,
              installsnapshot_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::timeout_now(google::protobuf::RpcController*, const timeout_now_request* request,
              timeout_now_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
    }

void dataplane::heartbeat(google::protobuf::RpcController*, const heartbeat_request* request,
              heartbeat_response* response, google::protobuf::Closure* done) {
        _pm->process(request, response, done);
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

void dataplane::process_rpc_bench(google::protobuf::RpcController *controller,
                                    const osd::bench_request *request,
                                    osd::bench_response *response,
                                    google::protobuf::Closure *done)
{
    response->set_resp(request->req());
    done->Run();
}

dataplane::dataplane(pg_manager* pm, const std::shared_ptr<controlplane>& control,
                   msg::rpc_server& server)
  : _pm(pm), _controlplane(control), _server(server) {}

template<class Reply>
void dataplane::reply_leader(uint64_t pool, uint64_t pg, Reply* response,
                             google::protobuf::Closure* done) {
    _pm->locate_leader(pool, pg, [this, response, done](pg_manager::leader_location location) {
        auto state = location.state;
        if (state == 0 || location.retry_missing_address) {
            auto [address, port] = _controlplane->get_osd_addr(location.id, location.shard);
            if (address.empty() || !port) {
                state = location.retry_missing_address ? -EAGAIN : err::PG_LEADER_UNAVAILABLE;
            } else if (state == 0) {
                response->set_leader_id(location.id);
                response->set_leader_addr(std::move(address));
                response->set_leader_port(port);
            }
        }
        response->set_state(state);
        done->Run();
    });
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

void dataplane::get_leader(google::protobuf::RpcController* controller,
                             const osd::get_leader_request* request,
                             osd::get_leader_reply* response,
                             google::protobuf::Closure* done) {
    reply_leader(request->pool_id(), request->pg_id(), response, done);
}

void dataplane::process_get_leader(google::protobuf::RpcController*,
                                   const osd::pg_leader_request* request,
                                   osd::pg_leader_response* response, google::protobuf::Closure* done) {
    reply_leader(request->pool_id(), request->pg_id(), response, done);
}

void dataplane::process_create_pg(google::protobuf::RpcController*,
                                 const osd::create_pg_request* request,
                                 osd::create_pg_response* response, google::protobuf::Closure* done) {
    _controlplane->create_pg(request->pool_id(), request->pg_id(), request->vision_id(),
      [response, done](int rc) {
          response->set_state(rc);
          done->Run();
      });
}

void dataplane::process_add_node(google::protobuf::RpcController*, const osd::add_node_request* request,
                                 osd::add_node_response* response, google::protobuf::Closure* done) {
    _controlplane->process(request, response, done);
}

void dataplane::process_remove_node(google::protobuf::RpcController*, const osd::remove_node_request* request,
                                    osd::remove_node_response* response, google::protobuf::Closure* done) {
    _controlplane->process(request, response, done);
}

void dataplane::process_change_nodes(google::protobuf::RpcController*, const osd::change_nodes_request* request,
                                     osd::change_nodes_response* response, google::protobuf::Closure* done) {
    _controlplane->process(request, response, done);
}

void dataplane::process_acquire_write_ring(
  google::protobuf::RpcController* controller,
  const osd::acquire_write_ring_request* request,
  osd::acquire_write_ring_response* response,
  google::protobuf::Closure* done) {
    auto slot_count = request->slot_count() == 0 ? 16 : request->slot_count();
    auto slot_size = request->slot_size() == 0 ? 256 * 1024 : request->slot_size();
    auto lease_us = request->lease_us() == 0 ? 30ULL * 1000ULL * 1000ULL : request->lease_us();
    uint64_t id{};
    std::vector<msg::rpc_server::remote_slot> slots;
    const auto rc = _server.acquire_write_ring(controller, slot_count, slot_size, lease_us, id, slots);
    if (rc != 0) {
        response->set_state(rc);
        done->Run();
        return;
    }

    response->set_state(err::E_SUCCESS);
    response->set_queue_id(id);
    response->set_lease_us(lease_us);
    for (uint32_t i = 0; i < slots.size(); ++i) {
        auto* slot = response->add_slots();
        slot->set_slot_index(i);
        slot->set_remote_addr(slots[i].address);
        slot->set_remote_key(slots[i].key);
        slot->set_slot_size(slots[i].capacity);
    }
    done->Run();
}

void dataplane::process_commit_ring_write(
  google::protobuf::RpcController* controller,
  const osd::commit_ring_write_request* request,
  osd::write_reply* response,
  google::protobuf::Closure* done) {
    auto write_req = std::make_unique<osd::write_request>();
    const auto rc = _server.parse_write_ring(
      controller, request->queue_id(), request->slot_index(), request->serialized_size(), *write_req);
    if (rc != 0) {
        response->set_state(rc);
        done->Run();
        return;
    }

    _pm->process(std::move(write_req), response, done);
}
