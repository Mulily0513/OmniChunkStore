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
#include "pg/manager.h"
#include "pg/mutable/chunk_state_machine.h"
#include "pg/mutable/raftgroup/raft.h"
#include "runtime/err_num.h"
mutable_pg::mutable_pg(pg_manager* manager, std::shared_ptr<raft_server_t> raft,
                       std::shared_ptr<chunk_state_machine> machine)
  : _manager(manager), _raft(std::move(raft)), _machine(std::move(machine)) {}
int mutable_pg::request_status() const {
    if (!_raft->raft_is_leader()) return err::RAFT_ERR_NOT_LEADER;
    return raft_state_to_errno(_raft->raft_get_op_state());
}
int mutable_pg::leader_id() const { return _raft->raft_get_current_leader(); }
int mutable_pg::identity_for_diagnostics() const { return static_cast<int>(_raft->raft_get_identity()); }
int mutable_pg::stat(const std::string& object_name, uint32_t* size) {
    if (!_machine || !_machine->linearization()) return err::RAFT_ERR_NOT_LEADER;
    return _machine->stat_obj(object_name, size) ? err::E_SUCCESS : -ENOENT;
}
int mutable_pg::list(const std::string& prefix, const std::string& marker, uint32_t limit,
                     std::vector<object_store::object_info>* entries, bool* has_more) {
    if (!_machine || !_machine->linearization()) return err::RAFT_ERR_NOT_LEADER;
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
    uint32_t shard_id{};
    if (!_manager->get_pg_shard(request->pool_id(), request->pg_id(), shard_id)) {
        response->set_state(err::RAFT_ERR_NOT_FOUND_PG);
        done->Run();
        return;
    }

    // A node removed from a PG no longer has a cached Raft connection.  The
    // add path must restore that connection before the new node can be
    // caught up and receive the configuration entry.
    auto add_membership = [raft, request, response, done](void *, int result) {
        if (result != err::E_SUCCESS) {
            response->set_state(result);
            done->Run();
            return;
        }

        std::vector<raft_node_id_t> new_nodes = raft->raft_get_nodes_id();
        new_nodes.push_back(request->node().node_id());
        auto *complete = new membership_complete<osd::add_node_response>(response, done, std::move(new_nodes));
        raft->add_raft_membership(request->node(), complete);
    };

    _manager->create_peer_connection(
      request->node().node_id(),
      shard_id,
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
        response->set_state(err::RAFT_ERR_NO_FOUND_NODE);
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
