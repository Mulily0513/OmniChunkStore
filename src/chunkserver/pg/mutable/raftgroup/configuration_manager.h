/* Copyright (c) 2023 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
#pragma once

#include "core/raft_core.h"
#include "pg/types.h"
#include <deque>
#include <vector>
#include<memory>
#include <assert.h>
#include <absl/container/node_hash_map.h>

#include "pg/mutable/raftgroup/raft_types.h"
#include "transport/generated/raft_msg.pb.h"
#include "pg/mutable/raftgroup/raft_node.h"
#include "runtime/utils.h"

class raft_server_t;

class node_configuration{
public:
    friend class node_configuration_manager;

    node_configuration()
    : _index(0)
    , _term(0) {}

    node_configuration(raft_index_t index, raft_term_t term,
            std::vector<raft_node_info> new_nodes, std::vector<raft_node_info> nodes)
    : _index(index)
    , _term(term)
    , _nodes(std::move(nodes))
    , _new_nodes(std::move(new_nodes)) {}

    void add_node(raft_node_id_t node_id, std::string& address, int port){
        raft_node_info node;
        node.set_node_id(node_id);
        node.set_addr(address);
        node.set_port(port);
        _nodes.emplace_back(std::move(node));
    }

    bool find_node(raft_node_id_t node_id){
        for(auto &node: _nodes){
            if(node.node_id() == node_id)
                return true;
        }
        return false;
    }

    bool find_new_node(raft_node_id_t node_id){
        for(auto &node: _new_nodes){
            if(node.node_id() == node_id)
                return true;
        }
        return false;
    }

    int get_node_size(){
        return _nodes.size();
    }

    int get_new_node_size(){
        return _new_nodes.size();
    }

    std::vector<raft_node_id_t> get_nodes_id(){
        std::vector<raft_node_id_t> nodes_id;
        for(auto& node : _nodes){
            nodes_id.push_back(node.node_id());
        }
        return std::move(nodes_id);
    }

    const std::vector<raft_node_info>& get_nodes(){
        return _nodes;
    }

    const std::vector<raft_node_info>& get_new_nodes(){
        return _new_nodes;
    }

    raft_index_t get_index(){
        return _index;
    }

    raft_term_t get_term(){
        return _term;
    }
private:
    raft_index_t _index;
    raft_term_t  _term;
    std::vector<raft_node_info>   _nodes;
    /*
       raft成员变更过程中 CFG_JOINT阶段收到RAFT_LOGTYPE_CONFIGURATION类型的entry后，需要更新_new_nodes，表示新成员（既变更完成后的成员）。
       向其它节点发送消息（包括心跳、选举、数据）时应该向_nodes和_new_nodes中的所有节点都发送
    */
    std::vector<raft_node_info>   _new_nodes;
};

class node_configuration_manager{
public:
    node_configuration_manager(raft_server_t* raft, raft::membership_change& change);

    void add_node_configuration(node_configuration&& node_config){
        _configurations.emplace_back(std::move(node_config));
    }

    node_configuration& get_last_node_configuration(){
        assert(!_configurations.empty());
        return _configurations.back();
    }

    cfg_state get_state() const { return _change.state(); }
    bool begin() { return _change.begin(); }
    void reset_change();
    void cancel_change(int result);
    void resume_change();
    void advance_change();
    raft::membership_delta plan_change(const raft_configuration& target);
    void begin_catch_up(const raft_configuration& target);

    bool is_busy(){
        return get_state() != cfg_state::CFG_NONE;
    }

    void set_cfg_entry_complete(std::shared_ptr<raft_entry_t> cfg_entry, utils::context* cfg_complete){
        _cfg_entry = cfg_entry;
        _cfg_complete = cfg_complete;
    }

    void reset_cfg_entry_complete(){
        _cfg_entry = nullptr;
        _cfg_complete = nullptr;
    }

    void reset_cfg_entry(){
        _cfg_entry = nullptr;
    }

    void set_cfg_complete(utils::context* cfg_complete){
        _cfg_complete = cfg_complete;
    }

    auto get_cfg_entry_complete(){
        return std::make_pair(_cfg_entry, _cfg_complete);
    }

    void learner_result(int result, const std::shared_ptr<raft_node>& node);

    std::vector<std::shared_ptr<raft_node>> catch_up_nodes() const {
        std::vector<std::shared_ptr<raft_node>> nodes;
        nodes.reserve(_catch_up_nodes.size());
        for (const auto& [node_id, learner] : _catch_up_nodes)
            nodes.push_back(learner.node);
        return nodes;
    }

    bool defer_catch_up_probe(const std::shared_ptr<raft_node>& node) {
        if (get_state() != cfg_state::CFG_CATCHING_UP ||
            !_change.awaiting_learner(node->raft_node_get_id()))
            return false;
        const auto learner = _catch_up_nodes.find(node->raft_node_get_id());
        if (learner == _catch_up_nodes.end() || learner->second.node != node)
            return false;
        learner->second.retry_probe = true;
        return true;
    }

    void for_catch_up_probe(const each_node_func& send_heartbeat) {
        if (get_state() != cfg_state::CFG_CATCHING_UP)
            return;
        for (const auto& [node_id, learner] : _catch_up_nodes) {
            if (learner.retry_probe && _change.awaiting_learner(node_id))
                send_heartbeat(learner.node);
        }
    }

    std::shared_ptr<raft_node> get_catch_up_node(raft_node_id_t node_id){
        auto iter = _catch_up_nodes.find(node_id);
        if(iter == _catch_up_nodes.end())
            return nullptr;
        return iter->second.node;
    }

    class catch_up_node{
    public:
        bool retry_probe = false;
        std::shared_ptr<raft_node> node;

        catch_up_node(std::shared_ptr<raft_node> nodep)
        : node(std::move(nodep)) {}
    };

    bool find_node(raft_node_id_t node_id){
        return get_last_node_configuration().find_node(node_id);
    }

    bool find_new_node(raft_node_id_t node_id){
        return get_last_node_configuration().find_new_node(node_id);
    }

    int get_node_size(){
        return get_last_node_configuration().get_node_size();
    }

    int get_new_node_size(){
        return get_last_node_configuration().get_new_node_size();
    }

    void track_entry(raft_index_t index, bool joint){
        _change.track_entry(index, joint);
    }

    void updatet_raft_nodes_stat();

    void truncate_by_idx(raft_index_t index);

    bool save_node_configuration();

    bool load_node_configuration(raft_index_t stable, raft_index_t compacted, raft_index_t committed);

    // Refresh endpoint metadata learned from the current Monitor map. This
    // repairs configurations written by older versions that persisted peer
    // ports as zero and makes the repair durable for the next restart.
    bool refresh_node_endpoints(const std::vector<pg::osd_info_t>& osds, uint32_t shard_id);

private:
    void finish_change(int result);
    int append_configuration(raft_configuration& config);
    std::pair<bool, std::string> serialize();
    bool deserialize(std::string& data);

    raft_server_t* _raft;
    raft::membership_change& _change;
    std::deque<node_configuration> _configurations;

    //暂存类型位RAFT_LOGTYPE_ADD_NONVOTING_NODE的log entry
    std::shared_ptr<raft_entry_t> _cfg_entry;
    utils::context* _cfg_complete;

    //进入CFG_CATCHING_UP状态时设置，保存添加的所有节点
    absl::node_hash_map<raft_node_id_t, catch_up_node> _catch_up_nodes;

    std::string _pg_name;
};
