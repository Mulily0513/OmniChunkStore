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

#include "pg/types.h"
#include "pg/mutable/raftgroup/configuration_manager.h"
#include "pg/mutable/raftgroup/raft_node.h"
#include "pg/mutable/raftgroup/raft.h"
#include "runtime/memory/buffer_encoding.h"

node_configuration_manager::node_configuration_manager(raft_server_t* raft, raft::membership_change& change)
  : _raft(raft)
  , _change(change)
  , _cfg_entry(nullptr)
  , _cfg_complete(nullptr)
  , _pg_name(raft->raft_get_pg_name())
{}

void node_configuration_manager::reset_change(){
    reset_cfg_entry_complete();
    _catch_up_nodes.clear();
    _change.reset();
}

void node_configuration_manager::cancel_change(int result)
{
    auto* complete = _cfg_complete;
    reset_change();
    if (complete)
        complete->complete(result);
}

void node_configuration_manager::resume_change()
{
    auto& cfg = get_last_node_configuration();
    if (!cfg.get_new_nodes().empty() || cfg.get_index() > _raft->raft_get_commit_idx())
        _change.track_entry(cfg.get_index(), !cfg.get_new_nodes().empty());
}

raft::membership_delta node_configuration_manager::plan_change(const raft_configuration& target)
{
    std::vector<raft_node_id_t> voters;
    voters.reserve(target.new_nodes_size());
    for (const auto& peer : target.new_nodes())
        voters.push_back(peer.node_id());
    return raft::membership_change::plan(get_last_node_configuration().get_nodes_id(), voters);
}

void node_configuration_manager::begin_catch_up(const raft_configuration& target)
{
    auto delta = plan_change(target);
    for (const auto& peer : target.new_nodes()) {
        if (delta.added.count(peer.node_id()) != 0)
            _catch_up_nodes.try_emplace(peer.node_id(), std::make_shared<raft_node>(peer));
    }
    _change.begin_catch_up(std::move(delta));
}

void node_configuration_manager::finish_change(int result)
{
    auto* complete = _cfg_complete;
    reset_change();
    if (result == 0 && !find_node(_raft->raft_get_nodeid()))
        _raft->raft_step_down(get_last_node_configuration().get_index());
    _raft->send_pg_member_change_finished_notify(result, [complete, result](bool ok) {
        if (complete)
            complete->complete(ok ? result : err::PEER_NOT_CONNECTED);
    });
}

int node_configuration_manager::append_configuration(raft_configuration& config)
{
    auto entry = std::make_shared<raft_entry_t>();
    entry->set_type(RAFT_LOGTYPE_CONFIGURATION);
    config.SerializeToString(entry->mutable_meta());
    return _raft->raft_write_entry(std::move(entry), nullptr);
}

void node_configuration_manager::learner_result(int result, const std::shared_ptr<raft_node>& node)
{
    if (get_state() != cfg_state::CFG_CATCHING_UP || get_catch_up_node(node->raft_node_get_id()) != node)
        return;
    const auto action = _change.learner_result(node->raft_node_get_id(), result == 0);
    if (action == raft::membership_action::abort) {
        finish_change(result);
    } else if (action == raft::membership_action::append_joint || action == raft::membership_action::append_final) {
        raft_configuration config;
        raft_configuration target;
        target.ParseFromString(_cfg_entry->meta());
        *config.mutable_new_nodes() = target.new_nodes();
        reset_cfg_entry();
        if (action == raft::membership_action::append_joint) {
            for (const auto& peer : get_last_node_configuration().get_nodes())
                *config.add_old_nodes() = peer;
        }
        if (const int status = append_configuration(config); status != 0)
            finish_change(status);
    }
}

void node_configuration_manager::advance_change()
{
    switch (_change.on_commit(_raft->raft_get_commit_idx())) {
    case raft::membership_action::append_final: {
        if (_raft->raft_get_snapshot_in_progress())
            return;
        raft_configuration config;
        for (const auto& peer : get_last_node_configuration().get_new_nodes())
            *config.add_new_nodes() = peer;
        if (append_configuration(config) == 0)
            _change.track_entry(0, false);
        break;
    }
    case raft::membership_action::finish:
        finish_change(0);
        break;
    default:
        break;
    }
}

void node_configuration_manager::updatet_raft_nodes_stat(){
    std::vector<std::shared_ptr<raft_node>> new_add_nodes;
    for(auto &[node_id, catchup_node] : _catch_up_nodes){
        new_add_nodes.emplace_back(catchup_node.node);
    }
    auto &cfg = get_last_node_configuration();
    _raft->update_nodes_stat(cfg, new_add_nodes);
}

void node_configuration_manager::truncate_by_idx(raft_index_t index){
    bool update = false;
    while(!_configurations.empty()){
        auto &cfg = _configurations.back();
        if(cfg.get_index() >= index){
            _configurations.pop_back();
            update = true;
        }else{
            break;
        }
    }
    if(update){
        auto &cfg = _configurations.back();
        save_node_configuration();
        _raft->update_nodes_stat(cfg);
    }
}

bool node_configuration_manager::save_node_configuration(){
    auto [res, value] = serialize();
    if(!res){
        SPDK_INFOLOG(pg_group, "in pg %s , serialize node_configuration failed.\n", _pg_name.c_str());
        return false;
    }

    if(_raft->save_node_configuration(value) != 0){
        SPDK_INFOLOG(pg_group, "in pg %s , save_node_configuration failed.\n", _pg_name.c_str());
        return false;
    }
    return true;        
}

bool node_configuration_manager::load_node_configuration(
    raft_index_t stable, raft_index_t compacted, raft_index_t committed)
{
    auto val = _raft->load_node_configuration();
    if(!val.has_value()){
        SPDK_INFOLOG(pg_group, "in pg %s , no find node configuration\n", _pg_name.c_str());
        return false;    
    }
    if (!deserialize(*val))
        return false;
    bool pruned = false;
    while (!_configurations.empty()) {
        const auto index = _configurations.back().get_index();
        raft_term_t term{};
        if (index <= compacted || (index <= stable && _raft->raft_get_entry_term(index, term) &&
                                   term == _configurations.back().get_term()))
            break;
        if (index <= committed)
            return false;
        _configurations.pop_back();
        pruned = true;
    }
    return !_configurations.empty() && (!pruned || save_node_configuration());
}

bool node_configuration_manager::refresh_node_endpoints(
  const std::vector<pg::osd_info_t>& osds,
  uint32_t shard_id) {
    bool changed = false;
    for (const auto& osd : osds) {
        auto port_it = osd.sharded_ports.find(shard_id);
        if (port_it == osd.sharded_ports.end() || port_it->second.port == 0) {
            continue;
        }

        const auto port = static_cast<int32_t>(port_it->second.port);
        for (auto& configuration : _configurations) {
            for (auto& node : configuration._nodes) {
                if (node.node_id() != osd.node_id) {
                    continue;
                }
                if (node.addr() != osd.address || node.port() != port) {
                    node.set_addr(osd.address);
                    node.set_port(port);
                    changed = true;
                }
            }
            for (auto& node : configuration._new_nodes) {
                if (node.node_id() != osd.node_id) {
                    continue;
                }
                if (node.addr() != osd.address || node.port() != port) {
                    node.set_addr(osd.address);
                    node.set_port(port);
                    changed = true;
                }
            }
        }
    }

    if (changed && !save_node_configuration()) {
        SPDK_WARNLOG("persist refreshed raft node endpoints for pg %s failed\n", _pg_name.c_str());
    }
    return changed;
}

std::pair<bool, std::string> node_configuration_manager::serialize(){
    char* buf = (char*)spdk_malloc(1_MB,
            0x1000, NULL, SPDK_ENV_LCORE_ID_ANY,
            SPDK_MALLOC_DMA);
    spdk_buffer sbuf = spdk_buffer(buf, 1_MB);
    auto size = _configurations.size();
    bool rc;
    auto hand_end = [this, buf, &sbuf](bool res){
        if(res){
            std::string date(sbuf.get_buf(), sbuf.used());
            spdk_free(buf);
            return std::make_pair(res, std::move(date));
        }
        spdk_free(buf);
        return std::make_pair(res, std::string());
    };

    rc = PutFixed32(sbuf, size);
    if(!rc) return hand_end(false);
    auto iter = _configurations.begin();
    while(iter != _configurations.end()){
        auto index = iter->get_index();
        rc = PutFixed64(sbuf, index);
        if(!rc) return hand_end(false);
        auto term = iter->get_term();
        rc = PutFixed64(sbuf, term);
        if(!rc) return hand_end(false);

        auto &nodes = iter->get_nodes();
        rc = PutFixed32(sbuf, nodes.size());
        if(!rc) return hand_end(false);   
        for(auto& node : nodes){
            rc = PutFixed32(sbuf, node.node_id());
            if(!rc) return hand_end(false);   
            rc = PutString(sbuf, node.addr());
            if(!rc) return hand_end(false);    
            rc = PutFixed32(sbuf, node.port());
            if(!rc) return hand_end(false);                                  
        }         

        auto &new_nodes = iter->get_new_nodes();
        rc = PutFixed32(sbuf, new_nodes.size());
        if(!rc) return hand_end(false);     
        for(auto& new_node : new_nodes){
            rc = PutFixed32(sbuf, new_node.node_id());
            if(!rc) return hand_end(false);   
            rc = PutString(sbuf, new_node.addr());
            if(!rc) return hand_end(false);    
            rc = PutFixed32(sbuf, new_node.port());
            if(!rc) return hand_end(false);                     
        }                        
        iter++;
    }
    return hand_end(true);
}

bool node_configuration_manager::deserialize(std::string& data){
    char *date = const_cast<char*>(data.data());
    spdk_buffer sbuf(date, data.size());
    bool rc;
    auto hand_error = [this](bool res){
        if(!res)
            _configurations.clear();
        return res;
    };
    
    uint32_t cfg_size;
    rc = GetFixed32(sbuf, cfg_size);
    if(!rc) return hand_error(false);
    for(uint32_t i = 0; i < cfg_size; i++){
        node_configuration node_cfg;
        uint64_t index = 0;
        uint64_t  term = 0;

        rc = GetFixed64(sbuf, index);
        if(!rc) return hand_error(false);  
        rc = GetFixed64(sbuf, term);
        if(!rc) return hand_error(false); 
        node_cfg._index = index;
        node_cfg._term = term;
       
        uint32_t node_size = 0;
        uint32_t new_node_size = 0;
        uint32_t node_id;
        std::string addr;
        uint32_t port;
        rc = GetFixed32(sbuf, node_size);
        if(!rc) return hand_error(false);

        for(uint32_t j = 0; j < node_size; j++){
            raft_node_info node;
            rc = GetFixed32(sbuf, node_id);
            if(!rc) return hand_error(false);
            rc = GetString(sbuf, addr);
            if(!rc) return hand_error(false);
            rc = GetFixed32(sbuf, port);
            if(!rc) return hand_error(false);   
            node.set_node_id(node_id);
            node.set_addr(addr);
            node.set_port(port);
            node_cfg._nodes.emplace_back(std::move(node));              
        }

        rc = GetFixed32(sbuf, new_node_size);
        if(!rc) return hand_error(false); 
        for(uint32_t j = 0; j < new_node_size; j++){
            raft_node_info node;
            rc = GetFixed32(sbuf, node_id);
            if(!rc) return hand_error(false);
            rc = GetString(sbuf, addr);
            if(!rc) return hand_error(false);
            rc = GetFixed32(sbuf, port);
            if(!rc) return hand_error(false);   
            node.set_node_id(node_id);
            node.set_addr(addr);
            node.set_port(port);
            node_cfg._new_nodes.emplace_back(std::move(node));       
        } 

        _configurations.emplace_back(std::move(node_cfg));        
    }
    return true;
}
