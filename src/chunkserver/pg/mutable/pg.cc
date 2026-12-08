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
#include "pg/mutable/pg.h"
#include "pg/mutable/chunk_state_machine.h"
#include "pg/mutable/raftgroup/raft.h"
#include "error.h"
#include "transport/rpc/connect_cache.h"
mutable_pg::mutable_pg(uint32_t shard, std::shared_ptr<connect_cache> connections,
                       std::shared_ptr<raft_server_t> raft, std::shared_ptr<chunk_state_machine> machine)
  : _shard(shard), _connections(std::move(connections)), _raft(std::move(raft)), _machine(std::move(machine)) {}

void mutable_pg::activate() { _raft->active_raft(); }
void mutable_pg::stop(std::function<void(int)> done) {
    _machine->stop([done = std::move(done)](void*, int rc) { done(rc); }, nullptr);
}
void mutable_pg::destroy(utils::complete_fun done, void* arg) {
    _machine->destroy_objects([this, done = std::move(done)](void* arg, int rc) mutable {
        if (rc) return done(arg, rc);
        _machine->stop(std::move(done), arg);
    }, arg);
}
int mutable_pg::peer_status() const { return raft_state_to_errno(_raft->raft_get_op_state()); }
pg::pg_info_type mutable_pg::recovery_info() const {
    return {.pg_id = _raft->raft_get_pg_id(), .active = false, .osds = _raft->get_nodes_stat().get_node_ids()};
}

void mutable_pg::refresh_endpoints(const std::vector<pg::osd_info_t>& peers) {
    _raft->refresh_node_endpoints(peers, _shard);
}

int mutable_pg::request_status() const {
    if (!_raft->raft_is_leader()) return err::PG_NOT_LEADER;
    return raft_state_to_errno(_raft->raft_get_op_state());
}
int mutable_pg::leader_id() const { return _raft->raft_get_current_leader(); }
int mutable_pg::stat(const std::string& object_name, uint32_t* size) {
    if (!_machine || !_machine->linearization()) return err::PG_NOT_LEADER;
    return _machine->stat_obj(object_name, size) ? err::E_SUCCESS : -ENOENT;
}
int mutable_pg::list(const std::string& prefix, const std::string& marker, uint32_t limit,
                     std::vector<object_store::object_info>* entries, bool* has_more) {
    if (!_machine || !_machine->linearization()) return err::PG_NOT_LEADER;
    *entries = _machine->list_obj(prefix, marker, limit, has_more);
    return err::E_SUCCESS;
}

void mutable_pg::process(
        const osd::write_request* request,
        osd::write_reply* response,
        google::protobuf::Closure* done){
    _machine->write_and_wait(request, response, done);
}

void mutable_pg::process(
        const osd::read_request* request,
        osd::read_reply* response,
        google::protobuf::Closure* done){

    _machine->read_and_wait(request, response, done);
}

void mutable_pg::process(
        const osd::delete_request* request,
        osd::delete_reply* response,
        google::protobuf::Closure* done){
    _machine->delete_and_wait(request, response, done);
}

template<typename response_type>
class membership_complete : public utils::context {
public:
    membership_complete(
            response_type* response,
            google::protobuf::Closure* done,
            std::vector<int32_t> new_nodes)
    : _response(response)
    , _done(done)
    , _new_nodes(std::move(new_nodes)){}

    void finish(int r) override {
        SPDK_INFOLOG(osd, "finish change  membership, r %d\n", r);
        if(r == 0){
            for(auto node_id : _new_nodes){
                _response->add_new_nodes(node_id);
            }
        }
        _response->set_state(r);
        _done->Run();
    }
private:
    response_type* _response;
    google::protobuf::Closure* _done;
    std::vector<int32_t> _new_nodes;
};

void mutable_pg::process(
        const osd::add_node_request* request,
        osd::add_node_response* response,
        google::protobuf::Closure* done){
    auto raft = _machine->get_raft();
    // A node removed from a PG no longer has a cached Raft connection.  The
    // add path must restore that connection before the new node can be
    // caught up and receive the configuration entry.
    auto add_membership = [raft, request, response, done](bool connected) {
        if (!connected) {
            response->set_state(err::PG_OPERATION_FAILED);
            done->Run();
            return;
        }

        const auto state = raft_state_to_errno(raft->raft_get_op_state());
        if (state || !raft->raft_is_leader()) {
            response->set_state(state ? state : err::PG_NOT_LEADER);
            done->Run();
            return;
        }
        std::vector<raft_node_id_t> new_nodes = raft->raft_get_nodes_id();
        new_nodes.push_back(request->node().node_id());
        auto *complete = new membership_complete<osd::add_node_response>(response, done, std::move(new_nodes));
        raft->add_raft_membership(request->node(), complete);
    };

    _connections->update_endpoint(
      _shard,
      request->node().node_id(),
      request->node().addr(),
      request->node().port(),
      std::move(add_membership));
}

void mutable_pg::process(
        const osd::remove_node_request* request,
        osd::remove_node_response* response,
        google::protobuf::Closure* done){
    auto raft = _machine->get_raft();
    std::vector<raft_node_id_t> new_nodes = raft->raft_get_nodes_id();
    auto it = new_nodes.begin();
    bool found = false;
    while(it != new_nodes.end()){
        if(*it == request->node().node_id()){
            found = true;
            it = new_nodes.erase(it);
        }else
            it++;
    }

    if(!found){
        response->set_state(err::PG_NODE_NOT_FOUND);
        done->Run();
        return;
    }

    auto *complete = new membership_complete<osd::remove_node_response>(response, done, std::move(new_nodes));
    raft->remove_raft_membership(request->node(), complete);
}

void mutable_pg::process(
        const osd::change_nodes_request* request,
        osd::change_nodes_response* response,
        google::protobuf::Closure* done){
    auto raft = _machine->get_raft();
    std::vector<int32_t> new_nodes;
    std::vector<raft_node_info> nodes;
    for(int i = 0; i < request->new_nodes_size(); i++){
        new_nodes.push_back(request->new_nodes(i).node_id());
        nodes.emplace_back(request->new_nodes(i));
    }

    auto *complete = new membership_complete<osd::change_nodes_response>(response, done, std::move(new_nodes));
    raft->change_raft_membership(std::move(nodes), complete);
}

void mutable_pg::change_membership(const std::vector<pg::osd_info_t>& peers, utils::context* complete) {
    std::vector<raft_node_info> new_osds;
    for (const auto& peer : peers) {
        const auto endpoint = peer.sharded_ports.find(_shard);
        if (endpoint == peer.sharded_ports.end()) {
            if (complete) complete->complete(-ENODEV);
            return;
        }
        auto& node = new_osds.emplace_back();
        node.set_node_id(peer.node_id);
        node.set_addr(peer.address);
        node.set_port(endpoint->second.port);
    }
    auto& raft = _raft;
    if(!raft->raft_is_leader()){
        SPDK_INFOLOG(pg_group, "not leader of pg %lu.%lu\n", raft->raft_get_pool_id(), raft->raft_get_pg_id());
        if(complete)
            complete->complete(0);
        return;
    }

    std::map<raft_node_id_t, int> smp;
    int add_count = 0;
    int remove_count = 0;
    raft_node_info add_node;
    raft_node_info remove_node;

    for(auto& osd : new_osds){
        smp[osd.node_id()] = 1;
        auto it = raft->get_nodes_stat().get_node(osd.node_id());
        if(!it){
            add_count++;
            add_node = osd;
            SPDK_INFOLOG(pg_group, "add node %d to pg %lu.%lu\n", add_node.node_id(), raft->raft_get_pool_id(), raft->raft_get_pg_id());
        }
    }

    for(auto &node_stat : raft->get_nodes_stat()){
        if(smp.find(node_stat.first) == smp.end()){
            remove_node = node_stat.second->raft_get_node_info();
            remove_count++;
            SPDK_INFOLOG(pg_group, "remove node %d from pg %lu.%lu\n", remove_node.node_id(), raft->raft_get_pool_id(), raft->raft_get_pg_id());
        }
    }

    SPDK_INFOLOG(pg_group, "add_count %d remove_count %d\n", add_count, remove_count);
    if(add_count + remove_count >= 2){
        raft->change_raft_membership(std::move(new_osds), complete);
    }else if(add_count == 1){
        raft->add_raft_membership(add_node, complete);
    }else if(remove_count == 1){
        raft->remove_raft_membership(remove_node, complete);
    }else{
        if(complete)
            complete->complete(0);
    }
}

namespace {
struct snapshot_done final : utils::context {
    explicit snapshot_done(google::protobuf::Closure* done) : done(done) {}
    google::protobuf::Closure* done;
    void finish(int) override { done->Run(); }
};
}

void mutable_pg::handle(const msg_appendentries_t* request, msg_appendentries_response_t* response,
                        google::protobuf::Closure* done) {
    struct completion final : utils::context {
        explicit completion(google::protobuf::Closure* done) : done(done) {}
        google::protobuf::Closure* done;
        void finish(int) override { done->Run(); }
    };
    _raft->append_entries_to_buffer(request, response, new completion(done));
}

void mutable_pg::handle(const msg_requestvote_t* request, msg_requestvote_response_t* response,
                        google::protobuf::Closure* done) {
    _raft->raft_recv_requestvote(request->node_id(), request, response);
    done->Run();
}

void mutable_pg::handle(const snapshot_check_request* request, snapshot_check_response* response,
                        google::protobuf::Closure* done) {
    _raft->raft_recv_snapshot_check(request->node_id(), request, response, new snapshot_done(done));
}

void mutable_pg::handle(const installsnapshot_request* request, installsnapshot_response* response,
                        google::protobuf::Closure* done) {
    _raft->raft_recv_installsnapshot(request->node_id(), request, response, new snapshot_done(done));
}

void mutable_pg::handle(const timeout_now_request*, timeout_now_response* response,
                        google::protobuf::Closure* done) {
    _raft->raft_set_current_term(_raft->raft_get_current_term() + 1);
    _raft->raft_election_start();
    response->set_node_id(_raft->raft_get_nodeid());
    response->set_success(0);
    done->Run();
}

void mutable_pg::handle_heartbeat(const heartbeat_metadata& meta, msg_appendentries_t& request,
                                  msg_appendentries_response_t* response, utils::context* done) {
    request.set_node_id(meta.node_id());
    request.set_pool_id(meta.pool_id());
    request.set_pg_id(meta.pg_id());
    request.set_term(meta.term());
    request.set_prev_log_idx(meta.prev_log_idx());
    request.set_prev_log_term(meta.prev_log_term());
    request.set_leader_commit(meta.leader_commit());
    _raft->append_entries_to_buffer(&request, response, done);
}
