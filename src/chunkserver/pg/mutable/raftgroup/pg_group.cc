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
#include "pg_group.h"
#include "spdk/log.h"
#include "spdk/thread.h"
#include "spdk/env.h"
#include "spdk/util.h"

#include "localstore/storage_manager.h"

#include <absl/container/flat_hash_map.h>

SPDK_LOG_REGISTER_COMPONENT(pg_group)

int pg_group_t::create_pg(std::shared_ptr<state_machine> sm_ptr,  uint32_t shard_id, uint64_t pool_id,
            uint64_t pg_id, std::vector<pg::osd_info_t>&& osds, disk_log* log,
            std::shared_ptr<const pg_event_handlers> events){
    SPDK_INFOLOG(pg_group, "create pg %lu.%lu\n", pool_id, pg_id);
    int ret = 0;
    auto raft = raft_new(_client, log, sm_ptr, pool_id, pg_id, global_storage(shard_id).kvs(), events);

    raft->raft_set_timer();
    _pg_add(shard_id, raft, pool_id, pg_id);

    raft->init(std::move(osds), get_current_node_id(),
      _raft_heartbeat_period_time_msec, _raft_lease_time_msec, _raft_election_timeout_msec, shard_id);
    return 0;
}

void pg_group_t::load_pg(std::shared_ptr<state_machine> sm_ptr, uint32_t shard_id, uint64_t pool_id, uint64_t pg_id,
                disk_log *log, pg_complete cb_fn, void *arg, std::shared_ptr<const pg_event_handlers> events){
    auto raft = raft_new(_client, log, sm_ptr, pool_id, pg_id, global_storage(shard_id).kvs(), events);

    raft->raft_set_timer();
    raft->load(get_current_node_id(),
      [this, raft, shard_id, pool_id, pg_id, cb_fn = std::move(cb_fn)](void* arg, int rc) mutable {
        if (!rc) {
            _pg_add(shard_id, raft, pool_id, pg_id);
            return cb_fn(arg, 0);
        }
        // Preserve the log on disk and close its handle before reporting a failed load.
        raft->stop([this, raft, shard_id, pool_id, pg_id, rc, cb_fn = std::move(cb_fn)](void* arg, int close_rc) {
            if (close_rc) {
                SPDK_ERRLOG("Failed to close the log of PG %lu.%lu after recovery error: %d\n",
                            pool_id, pg_id, close_rc);
                _pg_add(shard_id, raft, pool_id, pg_id);
            }
            cb_fn(arg, rc);
        }, arg);
      }, arg, _raft_heartbeat_period_time_msec, _raft_lease_time_msec, _raft_election_timeout_msec);
}

void pg_group_t::delete_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, pg_complete cb_fn, void *arg){
    SPDK_INFOLOG(pg_group, "remove pg %lu.%lu\n", pool_id, pg_id);
    _pg_remove(shard_id, pool_id, pg_id, std::move(cb_fn), arg);
}

void pg_group_t::start(utils::complete_fun fun, void *arg)
{
    auto shard_num = _shard_mg.size();
    if (!shard_num) return fun(arg, 0);
    utils::multi_complete *complete = new utils::multi_complete(shard_num, core_sharded::get_core_sharded().count(), fun, arg);

    for (uint32_t i = 0; i < shard_num; i++)
    {
        SPDK_INFOLOG(pg_group, "starting shard manager on shard %d\n", i);
        const auto rc = _shard.invoke_on(
            i,
            [this, shard_id = i, complete](){
                SPDK_INFOLOG(pg_group, "started shard manager on shard %d\n", shard_id);
                _shard_mg[shard_id].start();
                complete->complete(0);
            });
        if (rc) complete->complete(rc);
    }
}

static int heartbeat_task(void *arg){
    shard_manager* manager = (shard_manager *)arg;
    manager->dispatch_heartbeats();
    return 0;
}

void shard_manager::start(){
    _heartbeat_timer = SPDK_POLLER_REGISTER(&heartbeat_task, this, HEARTBEAT_TIMER_INTERVAL_MSEC * 1000);
}

void shard_manager::stop(utils::complete_fun fun, void *arg)
{
    spdk_poller_unregister(&_heartbeat_timer);
    if(_pgs.size() == 0){
        fun(arg, 0);
        return;
    }
    utils::multi_complete *complete = new utils::multi_complete(_pgs.size(), 1, fun, arg);
    for(auto &[name, raft] : _pgs){
        raft->stop(utils::complete_done, complete);
    }
}

std::map<raft_node_id_t, shard_manager::node_heartbeat> shard_manager::get_heartbeat_requests() {
    std::map<raft_node_id_t, node_heartbeat> pending_beats;

    raft_time_t now = utils::get_time();
    for(auto& p : _pgs){
        auto raft = p.second;
        if(raft->raft_get_identity() != RAFT_STATE_LEADER){
            continue;
        }

        auto create_heartbeat_request = [this, raft, now, &pending_beats](std::shared_ptr<raft_node> node) mutable{
            if (raft->raft_is_self(node))
                return;
            SPDK_DEBUGLOG(pg_group, "node: %d pg: %lu.%lu suppress_heartbeats: %d heartbeating: %d  append_time: %lu heartbeat_timeout: %d now: %lu\n",
                                node->raft_node_get_id(), raft->raft_get_pool_id(), raft->raft_get_pg_id(),
                                node->raft_get_suppress_heartbeats(),
                                node->raft_node_is_heartbeating(), node->raft_get_append_time(),
                                raft->raft_get_heartbeat_timeout(), now);
            if(node->raft_get_suppress_heartbeats())
                return;

            // if(node->raft_node_is_heartbeating())
                // return;
            if(node->raft_get_append_time() + raft->raft_get_heartbeat_timeout() > now)
                return;

            SPDK_DEBUGLOG(pg_group, "------ heartbeat to node: %d pg: %lu.%lu\n",
                                node->raft_node_get_id(), raft->raft_get_pool_id(), raft->raft_get_pg_id());
            // node->raft_node_set_heartbeating(true);
            node->raft_set_append_time(now);

            raft->raft_set_election_timer(now);

            raft_index_t next_idx = node->raft_node_get_next_idx();
            raft_term_t term = 0;
            auto got = raft->raft_get_entry_term(next_idx - 1, term);
            if(!got && next_idx - 1 != 0){
                return;
            }

            auto& batch = pending_beats[node->raft_node_get_id()];
            if (!batch.request) batch.request = std::make_unique<heartbeat_request>();
            batch.targets.emplace_back(raft);
            auto* meta_ptr = batch.request->add_heartbeats();
            meta_ptr->set_node_id(raft->raft_get_nodeid());
            meta_ptr->set_target_node_id(node->raft_node_get_id());
            meta_ptr->set_pool_id(raft->raft_get_pool_id());
            meta_ptr->set_pg_id(raft->raft_get_pg_id());
            meta_ptr->set_term(raft->raft_get_current_term());
            meta_ptr->set_prev_log_idx(next_idx - 1);

            meta_ptr->set_prev_log_term(term);
            meta_ptr->set_leader_commit(raft->raft_get_commit_idx());
        };
        raft->for_each_node(create_heartbeat_request);
    }

    return pending_beats;
}

void shard_manager::dispatch_heartbeats() {
    auto requests = get_heartbeat_requests();
    for (auto& [node, batch] : requests) {
        _group->get_raft_client_proto().send_heartbeat(node, std::move(batch.request), std::move(batch.targets));
    }
}
