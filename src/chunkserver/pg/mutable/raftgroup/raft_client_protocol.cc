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
#include "pg/mutable/raftgroup/raft.h"
#include "pg/mutable/raftgroup/raft_client_protocol.h"
#include "pg/mutable/raftgroup/pg_group.h"
#include "transport/generated/internal_osd.pb.h"

namespace {

class create_pg_msg_source {
public:
    create_pg_msg_source(
      osd::create_pg_request* request,
      uint32_t shard_id,
      int32_t target_node_id,
      std::shared_ptr<msg::rpc_connection> conn,
      std::function<void(int)> cb,
      raft_client_protocol* rcp)
      : _request(request)
      , _shard_id(shard_id)
      , _target_node_id(target_node_id)
      , _conn(std::move(conn))
      , _cb(std::move(cb))
      , _rcp(rcp) {}

    ~create_pg_msg_source() {
        if (_request) {
            delete _request;
        }
    }

    void process_response() {
        auto& core_shard = core_sharded::get_core_sharded();
        const auto rc = core_shard.invoke_on(
          _shard_id,
          [this]() {
            int result = response.state();
            if (ctrlr.Failed()) {
                _rcp->remove_connect(_shard_id, _target_node_id, [](void*, int){});
                result = err::PEER_NOT_CONNECTED;
            }
            if (_cb) {
                _cb(result);
            }
            delete this;
          });
        if (rc)
            delete this;
    }

    msg::rpc_controller ctrlr;
    osd::create_pg_response response;

private:
    osd::create_pg_request* _request;
    uint32_t _shard_id;
    int32_t _target_node_id;
    std::shared_ptr<msg::rpc_connection> _conn;
    std::function<void(int)> _cb;
    raft_client_protocol* _rcp;
};

} // namespace

bool raft_can_receive_reply(raft_server_t& raft) {
    const auto state = raft.raft_get_op_state();
    return state != raft_op_state::RAFT_DOWN && state != raft_op_state::RAFT_DELETE;
}

bool raft_owns_snapshot_reply(const raft_server_t& raft, int32_t target, uint64_t generation) {
    return raft.owns_snapshot_reply(target, generation);
}

void raft_fail_snapshot_transfer(raft_server_t& raft, int32_t target, uint64_t generation) {
    raft.fail_snapshot_transfer(target, generation);
}

bool raft_owns_vote_reply(const raft_server_t& raft, int64_t term, bool prevote,
                          uint64_t generation) {
    return raft.owns_vote_reply(term, prevote, generation);
}

bool raft_owns_append_reply(const raft_server_t& raft, int64_t request_term) {
    return raft.owns_leader_completion(request_term);
}

static bool valid_append_confirmation(const msg_appendentries_response_t& response,
                                      raft_term_t term, raft_index_t previous, int entries,
                                      raft_node_id_t target)
{
    return response.term() != term || response.success() != 1 ||
           (response.node_id() == target &&
            raft::core::confirms_request(response.current_idx(), previous, entries));
}

void heartbeat_source::process_response() {
    auto& core_shard = core_sharded::get_core_sharded();
    const auto rc = core_shard.invoke_on(_shard_id, [this] {
        std::unique_ptr<heartbeat_source> completion(this);
        const auto count = _request->heartbeats_size();
        const bool failed = ctrlr.Failed();
        for (int i = 0; i < count; ++i) {
            auto raft = _targets[i].lock();
            if (!raft || !raft_owns_append_reply(*raft, _request->heartbeats(i).term()))
                continue;
            const auto& request = _request->heartbeats(i);
            if (failed || i >= response.meta_size() ||
                !valid_append_confirmation(response.meta(i), request.term(), request.prev_log_idx(), 0, _target_node_id)) {
                if (auto node = raft->raft_get_node(_target_node_id)) node->raft_set_suppress_heartbeats(false);
            } else {
                raft->raft_process_appendentries_reply(response.mutable_meta(i), true);
            }
        }
        if (failed) _rcp->remove_connect(_shard_id, _target_node_id, [](void*, int) {});
    });
    if (rc) delete this;
}

void process_disconnect_rpc(raft_client_protocol* rcp, raft_server_t *raft, uint32_t shard_id, int32_t target_node_id){
    SPDK_INFOLOG(pg_group, "pg %lu.%lu in node %d, the network connection to %d is disconnected\n",
                       raft->raft_get_pool_id(), raft->raft_get_pg_id(), raft->raft_get_nodeid(), target_node_id);
    rcp->remove_connect(shard_id, target_node_id, [](void *, int ){});
}

void process_appendentries_response(raft_server_t *raft, msg_appendentries_response_t* response, 
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id,
        const msg_appendentries_t& request){
    if (clr->Failed()){
        process_disconnect_rpc(rcp, raft, shard_id, target_node_id);
        auto node = raft->raft_get_cfg_node(target_node_id);
        if(node){
            node->raft_set_suppress_heartbeats(false);
        }
        return;
    }
    if (!valid_append_confirmation(*response, request.term(), request.prev_log_idx(), request.entries_size(),
                                   target_node_id)) {
        if (auto node = raft->raft_get_cfg_node(target_node_id))
            node->raft_set_suppress_heartbeats(false);
        return;
    }
    raft->raft_process_appendentries_reply(response);
}

void process_requestvote_response(raft_server_t *raft, msg_requestvote_response_t* response, 
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id){
    if (clr->Failed()){
        process_disconnect_rpc(rcp, raft, shard_id, target_node_id);
        return;
    }
    raft->raft_process_requestvote_reply(response);
}

void process_timeout_now_response(raft_server_t *raft, timeout_now_response* response, 
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id){
    if (clr->Failed()){
        process_disconnect_rpc(rcp, raft, shard_id, target_node_id);
        return;
    }
    raft->raft_process_timeout_now_reply(response);
}

void process_snapshot_check_response(raft_server_t *raft, snapshot_check_response* response, 
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id){
    if (clr->Failed()){
        process_disconnect_rpc(rcp, raft, shard_id, target_node_id);
        return;
    }
    raft->raft_process_snapshot_check_reply(response);
}

void process_installsnapshot_response(raft_server_t *raft, installsnapshot_response* response, 
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id){
    if (clr->Failed()){
        process_disconnect_rpc(rcp, raft, shard_id, target_node_id);
        return;
    }
    raft->raft_process_installsnapshot_reply(response);
}

int raft_client_protocol::send_appendentries(raft_server_t *raft, int32_t target_node_id, msg_appendentries_t* request){
    auto shard_id = _get_shard_id();
    auto connection = _cache->get_connect(shard_id, target_node_id);
    if(!connection){
        SPDK_INFOLOG(pg_group, "pg %lu.%lu in node %d not connect to node %d\n",
                           raft->raft_get_pool_id(), raft->raft_get_pg_id(), raft->raft_get_nodeid(), target_node_id);
        return err::PEER_NOT_CONNECTED;
    }
    auto source = new common_msg_source<msg_appendentries_t, msg_appendentries_response_t>(request, raft->weak_from_this(),
            target_node_id, shard_id, this);
    auto done = google::protobuf::NewCallback(source,
            &common_msg_source<msg_appendentries_t, msg_appendentries_response_t>::process_response);
    rpc_service_raft_Stub stub(connection.get());
    stub.append_entries(&source->ctrlr, request, &source->response, done);
    return err::E_SUCCESS;
}

int raft_client_protocol::send_create_pg(
  int32_t target_node_id,
  uint64_t pool_id,
  uint64_t pg_id,
  int64_t revision_id,
  std::function<void(int)> cb) {
    auto shard_id = _get_shard_id();
    auto conn = _cache->get_connect(shard_id, target_node_id);
    if (!conn) {
        SPDK_INFOLOG(pg_group, "pg %lu.%lu not connect to node %d in shard %u\n",
                     pool_id, pg_id, target_node_id, shard_id);
        return err::PEER_NOT_CONNECTED;
    }

    auto* request = new osd::create_pg_request();
    request->set_pool_id(pool_id);
    request->set_pg_id(pg_id);
    request->set_vision_id(revision_id);

    auto* source = new create_pg_msg_source(request, shard_id, target_node_id, conn, std::move(cb), this);
    auto* done = google::protobuf::NewCallback(source, &create_pg_msg_source::process_response);
    osd::internal_rpc_service_osd_Stub stub(conn.get());
    stub.process_create_pg(&source->ctrlr, request, &source->response, done);
    return err::E_SUCCESS;
}

int raft_client_protocol::send_vote(raft_server_t *raft, int32_t target_node_id, msg_requestvote_t *request)
{
    auto shard_id = _get_shard_id();
    auto connection = _cache->get_connect(shard_id, target_node_id);
    if (!connection)
    {
        SPDK_INFOLOG(pg_group, "pg %lu.%lu in node %d not connect to node %d\n",
                           raft->raft_get_pool_id(), raft->raft_get_pg_id(), raft->raft_get_nodeid(), target_node_id);
        delete request;
        return err::PEER_NOT_CONNECTED;
    }
    auto source = new common_msg_source<msg_requestvote_t, msg_requestvote_response_t>(request, raft->weak_from_this(),
                                                                                       target_node_id, shard_id, this, raft->campaign_generation());
    auto done = google::protobuf::NewCallback(source,
                                              &common_msg_source<msg_requestvote_t, msg_requestvote_response_t>::process_response);
    rpc_service_raft_Stub stub(connection.get());
    stub.vote(&source->ctrlr, request, &source->response, done);
    return err::E_SUCCESS;
}

int raft_client_protocol::send_heartbeat(int32_t target_node_id, std::unique_ptr<heartbeat_request> request,
                                          std::vector<std::weak_ptr<raft_server_t>> targets) {
    const auto shard_id = _get_shard_id();
    auto connection = _cache->get_connect(shard_id, target_node_id);
    if (!connection) {
        std::shared_ptr<raft_server_t> raft;
        for (const auto& target : targets) {
            raft = target.lock();
            if (raft && raft_can_receive_reply(*raft)) break;
            raft.reset();
        }
        auto node = raft ? raft->raft_get_cfg_node(target_node_id) : nullptr;
        if (!node) return err::PEER_NOT_CONNECTED;

        const auto info = node->raft_get_node_info();
        // The copyable callback owns the request until the connection is ready.
        auto pending = std::shared_ptr<heartbeat_request>(std::move(request));
        create_connect(target_node_id, shard_id, info.addr(), info.port(),
          [this, target_node_id, pending = std::move(pending), targets = std::move(targets)](void*, int rc) mutable {
              if (rc != err::E_SUCCESS) return;
              auto request = std::make_unique<heartbeat_request>();
              request->Swap(pending.get());
              send_heartbeat(target_node_id, std::move(request), std::move(targets));
          });
        return err::E_SUCCESS;
    }

    auto* wire = request.release();
    auto* source = new heartbeat_source(wire, std::move(targets), shard_id, target_node_id, this);
    source->ctrlr.set_priority();
    auto done = google::protobuf::NewCallback(source, &heartbeat_source::process_response);
    rpc_service_raft_Stub stub(connection.get());
    stub.heartbeat(&source->ctrlr, wire, &source->response, done);
    return err::E_SUCCESS;
}

int raft_client_protocol::send_timeout_now(raft_server_t *raft, int32_t target_node_id, timeout_now_request* request){
    auto shard_id = _get_shard_id();
    auto connection = _cache->get_connect(shard_id, target_node_id);
    if(!connection){
        SPDK_INFOLOG(pg_group, "pg %lu.%lu in node %d not connect to node %d\n",
                           raft->raft_get_pool_id(), raft->raft_get_pg_id(), raft->raft_get_nodeid(), target_node_id);
        delete request;
        return err::PEER_NOT_CONNECTED;
    }
    auto source = new common_msg_source<timeout_now_request, timeout_now_response>(request, raft->weak_from_this(),
            target_node_id, shard_id, this);
    auto done = google::protobuf::NewCallback(source,
            &common_msg_source<timeout_now_request, timeout_now_response>::process_response);
    rpc_service_raft_Stub stub(connection.get());
    stub.timeout_now(&source->ctrlr, request, &source->response, done);
    return err::E_SUCCESS;
}

int raft_client_protocol::send_snapshot_check(raft_server_t *raft, int32_t target_node_id, snapshot_check_request *request)
{
    auto shard_id = _get_shard_id();
    auto connection = _cache->get_connect(shard_id, target_node_id);
    if (!connection)
    {
        SPDK_INFOLOG(pg_group, "pg %lu.%lu in node %d not connect to node %d\n",
                           raft->raft_get_pool_id(), raft->raft_get_pg_id(), raft->raft_get_nodeid(), target_node_id);
        delete request;
        return err::PEER_NOT_CONNECTED;
    }
    auto source = new common_msg_source<snapshot_check_request, snapshot_check_response>(request, raft->weak_from_this(),
                                                                                         target_node_id, shard_id, this, raft->snapshot_transfer_generation());
    auto done = google::protobuf::NewCallback(source,
                                              &common_msg_source<snapshot_check_request, snapshot_check_response>::process_response);
    rpc_service_raft_Stub stub(connection.get());
    stub.snapshot_check(&source->ctrlr, request, &source->response, done);
    return err::E_SUCCESS;
}

int raft_client_protocol::send_install_snapshot(raft_server_t *raft, int32_t target_node_id, installsnapshot_request *request){
    auto shard_id = _get_shard_id();
    auto connection = _cache->get_connect(shard_id, target_node_id);
    if(!connection){
        SPDK_INFOLOG(pg_group, "pg %lu.%lu in node %d not connect to node %d\n",
                           raft->raft_get_pool_id(), raft->raft_get_pg_id(), raft->raft_get_nodeid(), target_node_id);
        delete request;
        return err::PEER_NOT_CONNECTED;
    }
    auto source = new common_msg_source<installsnapshot_request, installsnapshot_response>(request, raft->weak_from_this(),
            target_node_id, shard_id, this, raft->snapshot_transfer_generation());
    auto done = google::protobuf::NewCallback(source,
            &common_msg_source<installsnapshot_request, installsnapshot_response>::process_response);
    rpc_service_raft_Stub stub(connection.get());
    stub.install_snapshot(&source->ctrlr, request, &source->response, done);
    return err::E_SUCCESS;
}
