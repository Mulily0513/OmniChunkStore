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
#include <algorithm>
#include <cerrno>

SPDK_LOG_REGISTER_COMPONENT(pg_group)

int pg_group_t::create_pg(std::shared_ptr<state_machine> sm_ptr,  uint32_t shard_id, uint64_t pool_id,
            uint64_t pg_id, std::vector<pg::osd_info_t>&& osds, disk_log* log,
            std::shared_ptr<const pg_event_handlers> events, bool defer_activation){
    SPDK_INFOLOG(pg_group, "create pg %lu.%lu\n", pool_id, pg_id);
    int ret = 0;
    auto raft = raft_new(_client, log, sm_ptr, pool_id, pg_id, global_storage(shard_id).kvs(), events);

    raft->raft_set_timer();
    _pg_add(shard_id, raft, pool_id, pg_id);

    const bool queued = raft->init(std::move(osds), get_current_node_id(),
      _raft_heartbeat_period_time_msec, _raft_lease_time_msec, _raft_election_timeout_msec, shard_id, defer_activation);
    return defer_activation && !queued ? -EIO : 0;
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
                complete->complete(_shard_mg[shard_id].start());
            });
        if (rc) complete->complete(rc);
    }
}

static int raft_heartbeat_poller(void *arg){
    shard_manager* manager = (shard_manager *)arg;
    manager->tick();
    return 0;
}

std::shared_ptr<const shard_manager::driver_list> shard_manager::driver_batch()
{
    if (!_driver_batch) {
        auto drivers = std::make_shared<driver_list>();
        drivers->reserve(_pgs.size());
        for (const auto& entry : _pgs) drivers->push_back(entry.second);
        _driver_batch = std::move(drivers);
    }
    return _driver_batch;
}

void shard_manager::tick()
{
    const auto drivers = driver_batch();
    for (const auto& raft : *drivers) {
        raft->raft_periodic();
        raft->run_background_work();
    }
    dispatch_heartbeats();
}

int shard_manager::poll_drivers()
{
    const auto now = spdk_get_ticks();
    const bool flush_proposals = now >= _next_flush_tick;
    if (flush_proposals) _next_flush_tick = now + _flush_interval_ticks;
    const auto drivers = driver_batch();
    bool processed = false;
    for (const auto& raft : *drivers) processed |= raft->poll_ready(flush_proposals);
    return processed ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
}

void shard_manager::add_pg(std::string& name, std::shared_ptr<raft_server_t> pg)
{
    _pgs[name] = pg;
    _driver_batch.reset();
    if (_trim_stopping) return;
    auto log = pg->raft_get_log();
    log->set_trim_notifier([this, weak = std::weak_ptr<raft_log>(log)] {
        if (!_trim_stopping) _pending_log_trims.push_back(weak);
    });
}

int shard_manager::poll_log_trims()
{
    constexpr size_t trim_budget = 8;
    const auto count = std::min(trim_budget, _pending_log_trims.size());
    bool busy = false;
    for (size_t i = 0; i < count; ++i) {
        auto log = _pending_log_trims.front().lock();
        _pending_log_trims.pop_front();
        if (log) busy |= log->run_scheduled_trim();
    }
    return busy ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
}

int shard_manager::start(){
    if (_raft_work_poller) return 0;
    constexpr uint64_t proposal_poll_us = 100;
    _flush_interval_ticks = std::max<uint64_t>(1, spdk_get_ticks_hz() / (1000000 / proposal_poll_us));
    _next_flush_tick = 0;
    _raft_heartbeat_poller = spdk_poller_register_named(
      raft_heartbeat_poller, this, HEARTBEAT_TIMER_INTERVAL_MSEC * 1000, "raft_heartbeat_poller");
    if (!_raft_heartbeat_poller) return -ENOMEM;
    const auto raft_work_poller = [](void* arg) -> int {
        return static_cast<shard_manager*>(arg)->poll_drivers();
    };
    _raft_work_poller = spdk_poller_register_named(raft_work_poller, this, 0, "raft_work_poller");
    if (_raft_work_poller) {
        const auto raft_log_trim_poller = [](void* arg) {
            return static_cast<shard_manager*>(arg)->poll_log_trims();
        };
        _raft_log_trim_poller =
          spdk_poller_register_named(raft_log_trim_poller, this, 5000, "raft_log_trim_poller");
        if (_raft_log_trim_poller) return 0;
        spdk_poller_unregister(&_raft_work_poller);
    }
    spdk_poller_unregister(&_raft_heartbeat_poller);
    return -ENOMEM;
}

void shard_manager::stop(utils::complete_fun fun, void *arg)
{
    _trim_stopping = true;
    spdk_poller_unregister(&_raft_log_trim_poller);
    _pending_log_trims.clear();
    spdk_poller_unregister(&_raft_heartbeat_poller);
    spdk_poller_unregister(&_raft_work_poller);
    auto stopping = driver_batch();
    _driver_batch.reset();
    if (stopping->empty()) {
        fun(arg, 0);
        return;
    }
    auto* complete = new utils::multi_complete(stopping->size() + 1, 1, std::move(fun), arg);
    for (const auto& raft : *stopping)
        raft->stop(utils::complete_done, complete);
    complete->complete(0);
}

std::map<raft_node_id_t, shard_manager::node_heartbeat> shard_manager::get_heartbeat_requests() {
    std::map<raft_node_id_t, node_heartbeat> pending_beats;

    raft_time_t now = utils::get_time();
    for(auto& p : _pgs){
        auto raft = p.second;
        auto create_heartbeat_request = [raft, now, &pending_beats](std::shared_ptr<raft_node> node) {
            const auto header = raft->take_heartbeat(node, now);
            if (!header)
                return;

            auto& batch = pending_beats[node->raft_node_get_id()];
            if (!batch.request) batch.request = std::make_unique<heartbeat_request>();
            batch.targets.emplace_back(raft);
            auto* meta_ptr = batch.request->add_heartbeats();
            meta_ptr->set_node_id(raft->raft_get_nodeid());
            meta_ptr->set_target_node_id(node->raft_node_get_id());
            meta_ptr->set_pool_id(raft->raft_get_pool_id());
            meta_ptr->set_pg_id(raft->raft_get_pg_id());
            meta_ptr->set_term(header->term);
            meta_ptr->set_prev_log_idx(header->previous);

            meta_ptr->set_prev_log_term(header->previous_term);
            meta_ptr->set_leader_commit(header->committed);
        };
        raft->for_each_heartbeat_node(create_heartbeat_request);
    }

    return pending_beats;
}

void shard_manager::dispatch_heartbeats() {
    auto requests = get_heartbeat_requests();
    for (auto& [node, batch] : requests) {
        _group->get_raft_client_proto().send_heartbeat(node, std::move(batch.request), std::move(batch.targets));
    }
}
