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
#include "service/monitor_client.h"
#include "transport/generated/monitor.pb.h"
#include "error.h"

namespace {
static void make_sharded_ports(
    const google::protobuf::Map<google::protobuf::uint32, msg::ShardCore>& proto_shard_ports,
    std::map<uint32_t, pg::core_shard_map>& osd_sharded_ports) {
    for (auto it = proto_shard_ports.begin(); it != proto_shard_ports.end(); ++it) {
        osd_sharded_ports.emplace(
          it->first,
          pg::core_shard_map{
            it->second.port(),
            it->second.coreid(),
            it->first});
    }
}
}

namespace monitor {

SPDK_LOG_REGISTER_COMPONENT(mon)

/*
 * spdk callbacks
 */

int core_poller_handler(void* arg) {
    auto* mon_cli = reinterpret_cast<monitor_client*>(arg);
    if (not mon_cli->is_running()) {
        return SPDK_POLLER_IDLE;
    }

    if (mon_cli->is_terminate()) {
        return SPDK_POLLER_IDLE;
    }

    auto is_busy = mon_cli->core_poller_handler();

    return is_busy ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
}

int send_cluster_map_request(void* arg) {
    auto* mon_cli = reinterpret_cast<monitor_client*>(arg);
    if (not mon_cli->is_running()) {
        return SPDK_POLLER_IDLE;
    }
    if (mon_cli->is_terminate()) {
        return SPDK_POLLER_IDLE;
    }
    mon_cli->send_cluster_map_request();
    return SPDK_POLLER_BUSY;
}

void do_start(void* arg) {
    auto* mon_cli = reinterpret_cast<monitor_client*>(arg);
    mon_cli->load_pgs();
    mon_cli->handle_start();
}

void do_stop(void* arg) {
    auto* ctx = reinterpret_cast<monitor_client::stop_context*>(arg);
    ctx->this_client->handle_stop(std::unique_ptr<monitor_client::stop_context>{ctx});
}

void do_start_cluster_map_poller(void* arg) {
    SPDK_INFOLOG(mon, "Starting clustermap poller...\n");
    auto* mon_cli = reinterpret_cast<monitor_client*>(arg);
    mon_cli->handle_start_cluster_map_poller();
}

void do_emplace_request(void* arg) {
    auto ctx = reinterpret_cast<monitor_client::request_context*>(arg);
    ctx->this_client->handle_emplace_request(ctx);
}

/*
 * methods
 */

void monitor_client::start() {
    if (not _current_thread) {
        SPDK_ERRLOG("ERROR: Cant get current spdk thread\n");
        throw std::runtime_error{"cant get current spdk thread"};
    }

    ::spdk_thread_send_msg(_current_thread, do_start, this);
}

void monitor_client::handle_start() {
	if (_is_running || _is_terminate) {
		return;
	}

    SPDK_INFOLOG(mon, "Starting monitor client...\n");

    // Control-plane admission/completions do not need a busy poll on every
    // data-plane iteration. Use SPDK's timer; the 3s map poll and 9s stale
    // connection threshold are unchanged, with at most 1ms scheduling delay.
    _core_poller.register_poller(monitor::core_poller_handler, this, 1000, "mon_core");

    _is_running = true;
}

void monitor_client::stop(std::optional<std::function<void()>>&& cb) {
    auto* ctx = new stop_context{this, std::move(cb)};
    ::spdk_thread_send_msg(_current_thread, do_stop, ctx);
}

void monitor_client::handle_stop(std::unique_ptr<monitor_client::stop_context> ctx) {
    if (_is_terminate) {
        return;
    }

    SPDK_INFOLOG(mon, "Stop the monitor client\n");
    _is_terminate = true;
    _get_cluster_map_poller.unregister_poller();
    _core_poller.unregister_poller();
    _cluster->stop();

    try {
        if (ctx->on_stop_cb.has_value()) {
            (ctx->on_stop_cb.value())();
        }
    } catch (const std::exception& e) {
        SPDK_ERRLOG(
          "Caught exception when executing callback on stopping monitor client: %s\n",
          e.what());
    }
}

void monitor_client::start_cluster_map_poller() {
    ::spdk_thread_send_msg(_current_thread, do_start_cluster_map_poller, this);
}

void monitor_client::handle_start_cluster_map_poller() {
    _get_cluster_map_poller.register_poller(
      monitor::send_cluster_map_request, this, _poll_period_us, "cluster_map");
}

void monitor_client::emplace_list_pool_request(on_response_callback_type&& cb) {
    auto req = std::make_unique<msg::Request>();
    [[maybe_unused]] auto _ = req->mutable_list_pools_request();
    auto* ctx = new monitor_client::request_context{
      this, std::move(req), std::monostate{}, std::move(cb)};
    enqueue_request(ctx);
}

void monitor_client::emplace_apply_id_request(const std::string& uuid, on_response_callback_type&& cb) {
    auto req = std::make_unique<msg::Request>();
    req->mutable_apply_id_request()->set_uuid(uuid);
    auto* ctx = new monitor_client::request_context{
      this, std::move(req), std::monostate{}, std::move(cb)};
    enqueue_request(ctx);
}

void monitor_client::handle_emplace_request(monitor_client::request_context* ctx) {
    _requests.push_back(std::unique_ptr<request_context>{ctx});
}

void monitor_client::send_cluster_map_request() {
    auto req = std::make_unique<msg::Request>();
    auto* cluster_req = req->mutable_get_cluster_map_request();

    auto* osd_req = cluster_req->mutable_gom_request();
    osd_req->set_currentversion(-1);
    osd_req->set_osdid(_self_osd_id);

    auto* pg_map_req = cluster_req->mutable_gpm_request();
    if (not _pg_map.pool_version.empty()) {
        for (const auto& pair : _pg_map.pool_version) {
            (*(pg_map_req->mutable_pool_versions()))[pair.first] = pair.second;
        }
    }

    _internal_requests.push_back(std::move(req));
}

bool monitor_client::core_poller_handler() {
    // Consume an already-received response before deciding that the monitor
    // connection is stale. Otherwise a response that arrived near the poll
    // boundary can be discarded by the reconnect path.
    bool is_busy = handle_response();
    auto now = std::chrono::system_clock::now();
    constexpr auto stale_cluster_map_timeout = std::chrono::microseconds(_poll_period_us * 3);
    auto last_cluster_progress = _last_cluster_map_at;
    auto connected_at = _cluster->connected_at();
    if (connected_at > last_cluster_progress) {
        last_cluster_progress = connected_at;
    }
    if (_last_cluster_map_at != std::chrono::system_clock::time_point{}
        && _request_counter > 0
        && _response_queue.empty()
        && now - last_cluster_progress > stale_cluster_map_timeout) {
        // Reconnect on the RPC worker. Reconnecting synchronously here would
        // block the SPDK reactor and stop all PG/Raft work on this core. The
        // worker coalesces duplicate requests while one is already pending.
        if (now - _last_reconnect_requested_at >= std::chrono::microseconds(_poll_period_us)
            && _cluster->request_reconnect()) {
            _last_reconnect_requested_at = now;
            if (_cluster_map_log_time_check.check_and_update()) {
                SPDK_WARNLOG(
                  "monitor client of osd %d has not received cluster map responses for %ld us, reconnecting\n",
                  _self_osd_id,
                  std::chrono::duration_cast<std::chrono::microseconds>(now - last_cluster_progress).count());
            }
        }
    }
    is_busy |= consume_request();
    return is_busy;
}

void monitor_client::create_pg(pg_map::pool_id_type pool_id, std::string& pool_name, pg_map::version_type pool_version, const msg::PGInfo &info){
    auto pit = std::make_unique<pg::pg_info_type>();
    pit->pg_id = info.pgid();
    pit->version = info.version();
    pit->active = true;
    std::string osd_str;
    for (auto osd_id : info.osdid()){
        pit->osds.push_back(osd_id);
        osd_str += std::to_string(osd_id) + ",";
    }
    SPDK_DEBUGLOG(mon, "core [%u] pool: %d pg: %lu version: %ld  osd_list: %s\n",
          ::spdk_env_get_current_core(), pool_id, pit->pg_id, pit->version, osd_str.data());
    _pg_map.pool_pg_map[pool_id].emplace(pit->pg_id, std::move(pit));
    _pg_map.add_pools(pool_id, pool_name);
}

void delete_pg_done(void *arg, int perrono) {
    auto ctx = (delete_pg_context *)arg;
    auto pool_id = ctx->pool_id;
    auto pg_id = ctx->pg_id;
    auto pool_version = ctx->pool_version;
    auto client = ctx->cli;

    auto &pg_map = client->get_pg_map();
    if(perrono != 0){
        SPDK_ERRLOG("delete pg %d.%d failed: %s\n", pool_id, pg_id, spdk_strerror(perrono));
        pg_map.set_pool_update(pool_id, pg_id, pool_version, -1);
        return;
    }

    pg_map.set_pool_update(pool_id, pg_id, pool_version, 0);
    SPDK_DEBUGLOG(mon, "delete pg %d.%d success.\n", pool_id, pg_id);
    pg_map.pool_pg_map[pool_id].erase(pg_id);
    if(pg_map.pool_pg_map[pool_id].empty()){
        pg_map.delete_pool(pool_id);
        SPDK_DEBUGLOG(mon, "delete pool %d success.\n", pool_id);
    }
    delete ctx;
}

void monitor_client::remove_pg(pg_map::pool_id_type pool_id, pg_map::pg_id_type pg_id, pg_map::version_type pool_version){
    auto ctx = new delete_pg_context{.cli = this, .pool_id = pool_id, .pg_id = pg_id, .pool_version = pool_version};

    _pg_map.set_pool_update(pool_id, pg_id, pool_version, 1);
    delete_pg_done(ctx, 0);
}

void monitor_client::process_pg_map(const msg::GetPgMapResponse& pg_map_response) {

    auto& pv = pg_map_response.poolid_pgmapversion();
    auto& ec = pg_map_response.errorcode();
    auto& pgs = pg_map_response.pgs();
    auto& pool_ids = pg_map_response.pools();

    auto pool_item = _pg_map.pool_pg_map.begin();
    while(pool_item != _pg_map.pool_pg_map.end()){
        auto pool_id = pool_item->first;
        if(_pg_map.pool_is_updating(pool_id)){
            SPDK_DEBUGLOG(mon, "pool %d is updating\n", pool_id);
            pool_item++;
            continue;
        }
        auto pool_version = _pg_map.pool_version[pool_id];
        auto& pg_infos = pool_item->second;
        pool_item++;

        if(!ec.contains(pool_id)){
            SPDK_WARNLOG("pool %d is deleted\n", pool_id);
            // Pool has been deleted
            auto pg_item = pg_infos.begin();
            while(pg_item != pg_infos.end()){
                auto pg_id = pg_item->first;
                pg_item++;
                remove_pg(pool_id, pg_id, pool_version);
            }
        }else{
            delete_pg_from_osd(pgs, pool_id, pg_infos); 
        }
    }

    if (pv.empty()) {
        SPDK_DEBUGLOG(mon, "Empty pg map from cluster map response\n");
        return;
    }
    SPDK_DEBUGLOG(mon, "ec count is %ld, pgs count is %ld\n", ec.size(), pgs.size());

    std::remove_cvref_t<decltype(ec)>::key_type pool_key{};
    for (auto& pair : ec) {
        pool_key = pair.first;
        if (pair.second == msg::GetPgMapErrorCode::PgMapSameVersion) {
            // The local PG map is already at the monitor's version. This is
            // the normal response for the periodic poll, not an error.
            continue;
        }
        SPDK_DEBUGLOG(mon, "pg map key is %d\n", pool_key);
        if (pair.second != msg::GetPgMapErrorCode::pgMapGetOk) {
            SPDK_ERRLOG("ERROR: get pg map(key: %d) return error: %d\n",
              pool_key, pair.second);
            continue;
        }

        if (!pgs.contains(pool_key) or !pv.contains(pool_key) or !pool_ids.contains(pool_key)) {
            SPDK_ERRLOG("pool %d has no pgmap, that is a error\n", pool_key);
            continue;
        }

        auto pools_it = pool_ids.find(pool_key);
        auto pool_name = pools_it->second;
        if(_pg_map.pool_is_updating(pool_key)){
            SPDK_DEBUGLOG(mon, "pool %d is updating\n", pool_key);
            continue;
        }

        SPDK_DEBUGLOG(mon, "going to process pg with key %d\n", pool_key);
        if (not _pg_map.pool_pg_map.contains(pool_key)) {
            auto info_it = pgs.find(pool_key);
            if (info_it == pgs.end()) {
                SPDK_DEBUGLOG(mon, "Cant find the info of pg %d\n", pool_key);
                continue;
            }

            // OSD PG creation is asynchronous. Do not acknowledge this map
            // version before every local PG has been durably created: a
            // failed create must receive the full map again on the next poll.
            _pg_map.pool_version.try_emplace(pool_key, 0);
            SPDK_DEBUGLOG(mon, "pgs size is %ld\n", pgs.size());

            for (auto& info : info_it->second.pi()) {
                create_pg(pool_key, pool_name, pv.at(pool_key), info);
            }

            if (!_pg_map.pool_update.contains(pool_key)) {
                _pg_map.pool_version[pool_key] = pv.at(pool_key);
            }

            continue;
        }

        if(_pg_map.pool_version[pool_key] == pv.at(pool_key)){
            // Check if any PG failed to be added when previously adding the pool
            auto info_it = pgs.find(pool_key);
            if (info_it == pgs.end()) {
                SPDK_DEBUGLOG(mon, "Cant find the info of pg %d\n", pool_key);
                continue;
            }

            for (auto& info : info_it->second.pi()){
                if(not _pg_map.pool_pg_map[pool_key].contains(info.pgid())){
                    create_pg(pool_key, pool_name, pv.at(pool_key), info);
                    continue;
                }

                // A restarted OSD restores its durable PG objects before it
                // receives the first cluster map.  Those entries are marked
                // inactive until the OSD-side client activates the loaded
                // Raft state machine.  The monitor pool version can still be
                // unchanged, so the normal version-equal fast path must not
                // hide this activation step.
                auto& pit = _pg_map.pool_pg_map[pool_key][info.pgid()];
                if (!pit->active) {
                    check_and_active_pg(pool_key, info.pgid(), pv.at(pool_key), info);
                }
            }
            continue;
        }

        /*
         *  The subsequent change_pg_membership call checks if the current OSD is the PG leader.
         *   If not, it is treated as a PG member update failure. On failure, neither PG nor pool version
         *   in _pg_map is updated. Once all PGs under the pool are processed (including PG creation
         *   and member updates), both versions are updated.
         *   On PG member update failure, the next process_pg_map call will retry since the pool version
         *   in _pg_map is stale:
         *       - If PG version in _pg_map matches monitor, no action needed.
         *       - If PG version in _pg_map is 0 (OSD just restarted), activate the PG.
         *       - If PG is still PgRemapped on monitor, retry change_pg_membership.
         *       - If PG is not PgRemapped on monitor, two cases:
         *         1. Current OSD not in monitors PG OSD list: OSD was removed, delete PG locally.
         */
        if (_pg_map.pool_version[pool_key] < pv.at(pool_key)) {
            auto info_it = pgs.find(pool_key);
            if (info_it == pgs.end()) {
                SPDK_DEBUGLOG(mon, "Cant find the info of pg %d\n", pool_key);
                continue;
            }

            auto process_pg = [this](pg_map::pool_id_type pool_id, const msg::PGInfo& info, int64_t pool_version_in_mon){
                auto pgid = info.pgid();
                auto& pit = _pg_map.pool_pg_map[pool_id][pgid];

                std::vector<int> osds_in_mon;
                for (auto osd_id : info.osdid()){
                    osds_in_mon.push_back(osd_id);
                }
                bool contain_in_monitor = in_monitor_list(info);

                // Current node is not in the monitors PG OSD list
                if(!contain_in_monitor ){
                    remove_pg(pool_id, pgid, _pg_map.pool_version[pool_id]);
                } else if(contain_in_monitor){
                    if(osds_in_mon.size() != pit->osds.size()){
                        _pg_map.set_pool_update(pool_id, pgid, pool_version_in_mon, 1);
                    }else if(!std::is_permutation(osds_in_mon.begin(), osds_in_mon.end(), pit->osds.begin())){
                        _pg_map.set_pool_update(pool_id, pgid, pool_version_in_mon, 1);
                    }else{
                        return;
                    }
                    pit->osds = osds_in_mon;
                    pit->version = info.version();
                    _pg_map.set_pool_update(pool_id, pgid, pool_version_in_mon, 0);
                }
            };

            SPDK_INFOLOG(mon, "pool %d version: %ld pool_version: %ld\n", pool_key, pv.at(pool_key), _pg_map.pool_version[pool_key]);
            for (auto& info : info_it->second.pi()) {
                auto pgid = info.pgid();
                if(_pg_map.pool_pg_map[pool_key].contains(pgid)){
                    auto& pit = _pg_map.pool_pg_map[pool_key][pgid];
                    if(info.version() == pit->version && pit->active)
                        continue;

                    check_and_active_pg(pool_key, pgid, pv.at(pool_key), info);
                    
                    if((info.state() & PgRemapped) == 0){
                        process_pg(pool_key, info, pv.at(pool_key));
                        continue;
                    }
                    
                    change_pg_membership(info, pool_key, pv.at(pool_key), pgid);
                }else{
                    create_pg(pool_key, pool_name, pv.at(pool_key), info);
                }
            }
        }
    }
}

void monitor_client::connect_osd(pg::osd_info_t &) {
}

void monitor_client::process_osd_map(std::shared_ptr<msg::Response> response) {
    auto& osd_map_response = response->get_cluster_map_response().gom_response();

    if (osd_map_response.errorcode() != msg::OsdMapErrorCode::ok) {
        SPDK_ERRLOG(
            "ERROR: get osd map return error, error code is %d\n",
            osd_map_response.errorcode());
        return;
    }

    auto monitor_osd_map_version = osd_map_response.osdmapversion();
    if (monitor_osd_map_version < _osd_map.version) {
        SPDK_ERRLOG(
            "Error: the version(%ld) of which monitor responsed is less than local ones(%ld)\n",
            monitor_osd_map_version, _osd_map.version);
        return;
    }

    const bool osd_map_changed = monitor_osd_map_version != _osd_map.version;
    if (osd_map_changed) {
        SPDK_DEBUGLOG(mon, "The version responing from monitor is %ld\n", monitor_osd_map_version);
        _osd_map.version = monitor_osd_map_version;
    }

    // Keep processing the OSD map even when its version is unchanged.  A
    // peer may have been unavailable when the previous map was received; in
    // that case connect_osd() marks the local entry down and a later poll
    // must be allowed to retry the connection.
    auto& osds = osd_map_response.osds();
    bool should_create_connect{false};

    for (int i{0}; i < osds.size(); ++i) {
        bool is_valid_addr{true};
        for (auto it = osds[i].sharded_ports().begin(); it != osds[i].sharded_ports().end(); ++it) {
            auto port = it->second.port();
            if (not valid_osd_address(osds[i].address(), port)) {
                SPDK_NOTICELOG(
                  "osd %d address %s:%d is invalid, skip it\n",
                  osds[i].osdid(),
                  osds[i].address().c_str(),
                  port);
                is_valid_addr = false;
                break;
            }
        }
        if (not is_valid_addr) {
            SPDK_INFOLOG(
              mon,
              "skip osd %d due to invalid address, ispendingcreate: %d\n",
              osds[i].osdid(),
              osds[i].ispendingcreate());
            continue;
        }

        auto osd_it = _osd_map.data.find(osds[i].osdid());
        if (osd_it != _osd_map.data.end()) {
            should_create_connect =
              not osd_it->second->isup and
              osds[i].isup() and
              osd_it->second->node_id != _self_osd_id;

            SPDK_DEBUGLOG(
              mon,
              "osd %d found, osd isup %d,  rsp osd isup %d, should_create_connect is %d\n",
              osd_it->second->node_id, osd_it->second->isup, osds[i].isup(), should_create_connect);

            osd_it->second->node_id = osds[i].osdid();
            osd_it->second->isin = osds[i].isin();
            osd_it->second->ispendingcreate = osds[i].ispendingcreate();
            auto& sharded_ports = osds[i].sharded_ports();
            osd_it->second->sharded_ports.clear();
            make_sharded_ports(sharded_ports, osd_it->second->sharded_ports);
            osd_it->second->address = osds[i].address();
            if(osd_it->second->isup && !osds[i].isup() && osd_it->second->node_id != _self_osd_id){
                SPDK_DEBUGLOG(mon, "osd %d is down, remove connect to it\n", osds[i].osdid());

                remove_osd_connect(osds[i].osdid(),
                  [this, node_id = osds[i].osdid()](void *, int ){
                    SPDK_DEBUGLOG(mon, "remove the connect to osd %d\n",node_id);
                  }
                );
                osd_it->second->isup = false;
            }
            osd_it->second->isup = osds[i].isup();
        } else {
            should_create_connect =
              osds[i].isup() and osds[i].osdid() != _self_osd_id;

            SPDK_DEBUGLOG(mon,
              "osd %d not found, rsp osd isup %d, should_create_connect is %d\n",
              osds[i].osdid(),
              osds[i].isup(),
              should_create_connect);

            auto osd_info = std::make_unique<pg::osd_info_t>(
              osds[i].osdid(),
              osds[i].isin(),
              osds[i].isup(),
              osds[i].ispendingcreate(),
              std::map<uint32_t, pg::core_shard_map>{},
              osds[i].address());
            auto& proto_shard_ports = osds[i].sharded_ports();
            make_sharded_ports(proto_shard_ports, osd_info->sharded_ports);

            auto [it, _] = _osd_map.data.emplace(osd_info->node_id, std::move(osd_info));
            osd_it = it;
        }

        auto& osd_info = *(osd_it->second);
        if (should_create_connect) {
            connect_osd(osd_info);
        }
    }

    auto data_it = _osd_map.data.begin();
    while(data_it != _osd_map.data.end()){
        auto it = std::find_if(
            osds.begin(), osds.end(),
            [k = data_it->first] (const auto& osd) {
                return osd.osdid() == k;
            }
        );

        if (it != osds.end()) {
            data_it++;
            continue;
        }

        auto node_id = data_it->first;
        data_it++;
        SPDK_DEBUGLOG(mon,
          "The osd with id %d not found in the newer osd map\n",
          node_id);
        
        remove_osd_connect(node_id,
          [this, node_id](void *, int res){
            if(res == err::E_SUCCESS){
              _osd_map.data.erase(node_id);
              SPDK_INFOLOG(mon, "remove the connect to osd %d\n",node_id);
            }
          }        
        );
    }

}

void monitor_client::process_clustermap_response(std::shared_ptr<msg::Response> response) {
    // PG creation needs the OSD address map. Apply the OSD map first;
    // otherwise the first response after pool creation can record the new PG
    // version before create_pg() has a chance to resolve its OSD members.
    process_osd_map(response);

    // Applying the control-plane map must not wait for data-plane peer
    // connections.  A connection can be unavailable while an OSD is
    // restarting, and the old response barrier could then block every later
    // PG map forever.  The connection callbacks update the local OSD state and
    // subsequent map polls retry them independently.
    process_pg_map(response->get_cluster_map_response().gpm_response());
    if (_cluster_map_init_cb) {
        try {
            _cluster_map_init_cb.value()();
        } catch (...) {
            SPDK_ERRLOG("ERROR: invoke the callback on getting cluster map at first time\n");
        }
        _cluster_map_init_cb = std::nullopt;
    }
}

bool monitor_client::submit_request(
  const msg::Request& req,
  cached_request_class request_class,
  request_context* request_ctx,
  std::shared_ptr<msg::Request> retry_request) {
    if (req.union_case() == msg::Request::UnionCase::kPgMemberChangeFinishRequest) {
        auto &pg_req = req.pg_member_change_finish_request();
        SPDK_DEBUGLOG(mon, "in pg %lu.%lu, send PgMemberChangeFinishRequest to mon result %d\n",
          pg_req.poolid(), pg_req.pgid(), pg_req.result());
    }

    const auto callback_retry_request = retry_request;
    const bool accepted = _cluster->call_async(
      req,
      [this, request_class, request_ctx, retry_request = callback_retry_request](
          int result, std::shared_ptr<msg::Response> response) mutable {
          auto completion = std::make_unique<rpc_completion>();
          completion->owner = this;
          completion->request_class = request_class;
          completion->request_ctx = request_ctx;
          completion->retry_request = std::move(retry_request);
          completion->result = result;
          completion->response = std::move(response);
          auto* raw_completion = completion.release();
          if (::spdk_thread_send_msg(_current_thread, monitor_client::do_rpc_completion, raw_completion) != 0) {
              delete raw_completion;
          }
      });
    if (not accepted) {
        return false;
    }

    ++_request_counter;
    if (req.union_case() == msg::Request::UnionCase::kGetClusterMapRequest) {
        SPDK_DEBUGLOG(mon,
          "osd %d sent cluster map request to monitor, in-flight %zu\n",
          _self_osd_id,
          _request_counter);
    }
    return true;
}

void monitor_client::do_rpc_completion(void* arg) {
    auto completion = std::unique_ptr<rpc_completion>{static_cast<rpc_completion*>(arg)};
    if (completion->owner->is_terminate()) {
        return;
    }
    completion->owner->handle_rpc_completion(std::move(completion));
}

void monitor_client::handle_rpc_completion(std::unique_ptr<rpc_completion> completion) {
    if (completion->result != 0 || not completion->response) {
        if (_request_counter > 0) {
            --_request_counter;
        }
        if (completion->request_class == cached_request_class::general) {
            auto it = std::find_if(
              _on_flight_requests.begin(),
              _on_flight_requests.end(),
              [request = completion->request_ctx](const auto& item) {
                  return item.get() == request;
              });
            if (it != _on_flight_requests.end()) {
                _requests.splice(_requests.begin(), _on_flight_requests, it);
            }
            _cached = cached_request_class::general;
        } else if (completion->retry_request) {
            _internal_requests.emplace_front(
              std::make_unique<msg::Request>(*completion->retry_request));
            _cached = cached_request_class::internal;
        }
        if (_log_time_check.check_and_update()) {
            SPDK_ERRLOG("ERROR: Monitor gRPC request failed, return code is %d\n", completion->result);
        }
        return;
    }

    _response_queue.push_back(std::move(completion->response));
}

void monitor_client::process_response(std::shared_ptr<msg::Response> response) {
    auto response_case = response->union_case();
    SPDK_DEBUGLOG(mon, "Got response type %d\n", response_case);

    switch (response_case) {
    case msg::Response::UnionCase::kGetClusterMapResponse:
        _last_cluster_map_at = std::chrono::system_clock::now();
        SPDK_DEBUGLOG(mon, "received cluster map response\n");
        process_clustermap_response(response);
        break;
    case msg::Response::UnionCase::kBootResponse: {
        SPDK_DEBUGLOG(mon, "Received osd boot response\n");

        auto& req_ctx = _on_flight_requests.front();
        if (response->boot_response().result() != 0) {
            SPDK_ERRLOG("EREOR: monitor notifies boot failed\n");
        }

        auto result = response->boot_response().result();

        req_ctx->cb(response_status(result), req_ctx.get());
        if(result == 0)
            SPDK_NOTICELOG("osd %d is booted\n", _self_osd_id);
        _on_flight_requests.pop_front();
        break;
    }
    case msg::Response::UnionCase::kApplyIdResponse: {
        SPDK_DEBUGLOG(mon, "Received OSD apply-id response\n");

        if (_on_flight_requests.empty()) {
            SPDK_ERRLOG("Received OSD apply-id response without an in-flight request\n");
            break;
        }

        auto& req_ctx = _on_flight_requests.front();
        const auto& apply_response = response->apply_id_response();
        auto result = std::make_unique<apply_id_response>();
        result->uuid = apply_response.uuid();
        result->id = apply_response.id();
        result->errorcode = apply_response.errorcode();
        const auto status = result->errorcode == msg::ApplyIdOk
          ? response_status::ok
          : response_status::server_error;
        req_ctx->response_data = std::move(result);
        req_ctx->cb(status, req_ctx.get());
        _on_flight_requests.pop_front();
        break;
    }
    case msg::Response::UnionCase::kLeaderBeElectedResponse: {
        SPDK_DEBUGLOG(mon, "Received leader be elected response\n");

        auto& req_ctx = _on_flight_requests.front();
        response_status status;
        if(not response->leader_be_elected_response().ok())
            status = response_status::fail;
        else
            status = response_status::ok;

        req_ctx->cb(status, req_ctx.get());
        _on_flight_requests.pop_front();
        break;
    }
    case msg::Response::UnionCase::kPgMemberChangeFinishResponse: {
        SPDK_DEBUGLOG(mon, "Received pg_member_change_finish_request response\n");
        auto& req_ctx = _on_flight_requests.front();
        response_status status;

        if(not response->pg_member_change_finish_response().ok())
            status = response_status::fail;
        else
            status = response_status::ok;

        req_ctx->cb(status, req_ctx.get());
        _on_flight_requests.pop_front();
        break;
    }
    case msg::Response::UnionCase::kListPoolsResponse: {
        SPDK_DEBUGLOG(mon, "Received list pools response\n");
        auto& response_pools = response->list_pools_response().pi();
        auto pools_size = response_pools.size();

        SPDK_DEBUGLOG(mon, "List pool size is %d\n", pools_size);

        auto pools_info = std::make_unique<pools>(pools_size, nullptr);
        pools_info->data = std::make_unique<pools::pool[]>(pools_size);

        for (int i{0}; i < pools_size; ++i) {
            pools_info->data[i].pool_id = response_pools.at(i).poolid();
            pools_info->data[i].name = response_pools.at(i).name();
            pools_info->data[i].pg_size = response_pools.at(i).pgsize();
            pools_info->data[i].pg_count = response_pools.at(i).pgcount();
            pools_info->data[i].failure_domain = response_pools.at(i).failuredomain();
            pools_info->data[i].root = response_pools.at(i).root();
        }

        auto& req_ctx = _on_flight_requests.front();
        req_ctx->response_data = std::move(pools_info);
        req_ctx->cb(response_status::ok, req_ctx.get());
        _on_flight_requests.pop_front();
        break;
    }
    case msg::Response::UnionCase::kDataStatisticsResponse: {
        SPDK_DEBUGLOG(mon, "Received data statistics response\n");

        auto& req_ctx = _on_flight_requests.front();
        response_status status;
        if(not response->data_statistics_response().ok())
            status = response_status::fail;
        else
            status = response_status::ok;

        req_ctx->cb(status, req_ctx.get());
        _on_flight_requests.pop_front();
        break;
    }
    default:
        SPDK_NOTICELOG(
          "Skipping monitor response with response case %d\n",
          static_cast<std::underlying_type_t<msg::Response::UnionCase>>(response_case));
    }
}

bool monitor_client::handle_response() {
    if(is_terminate())
        return false;   
    
    if (_request_counter == 0 || _response_queue.empty()) {
        return false;
    }

    auto response = std::move(_response_queue.front());
    _response_queue.pop_front();
    --_request_counter;
    SPDK_DEBUGLOG(mon,
      "osd %d received monitor response case %d, remaining in-flight %zu\n",
      _self_osd_id,
      static_cast<int>(response->union_case()),
      _request_counter);
    process_response(response);

    return true;
}

void monitor_client::enqueue_request(monitor_client::request_context* ctx) {
    if (::spdk_env_get_current_core() == _current_core) {
        _requests.push_back(std::unique_ptr<request_context>{ctx});
        return;
    }

    ::spdk_thread_send_msg(_current_thread, monitor::do_emplace_request, ctx);
}

void monitor_client::consume_general_request() {
    auto& head_req = _requests.front();
    if (not submit_request(*head_req->req, cached_request_class::general, head_req.get())) {
        _cached = monitor_client::cached_request_class::general;
        if (_log_time_check.check_and_update()) {
            SPDK_ERRLOG("ERROR: Monitor RPC queue rejected a general request\n");
        }
    } else {
        _cached = monitor_client::cached_request_class::none;
        _on_flight_requests.push_back(std::move(head_req));
        _requests.pop_front();
    }
}

void monitor_client::consume_internal_request() {
    auto request = std::move(_internal_requests.front());
    _internal_requests.pop_front();
    auto retry_request = std::shared_ptr<msg::Request>{request.release()};
    if (not submit_request(
          *retry_request,
          cached_request_class::internal,
          nullptr,
          retry_request)) {
        _internal_requests.emplace_front(
          std::make_unique<msg::Request>(*retry_request));
        _cached = monitor_client::cached_request_class::internal;
        if (_log_time_check.check_and_update()) {
            SPDK_ERRLOG("ERROR: Monitor RPC queue rejected an internal request\n");
        }
    } else {
        SPDK_DEBUGLOG(mon, "Consumed 1 internal request\n");
        _cached = monitor_client::cached_request_class::none;
    }
}

bool monitor_client::consume_request() {
    if(is_terminate())
        return false;        

    bool ret{false};

    switch (_cached) {
    case monitor_client::cached_request_class::none: {
        if (not _requests.empty()) {
            consume_general_request();
            ret = true;
        }

        if (not _internal_requests.empty()) {
            consume_internal_request();
            ret = true;
        }

        break;
    }
    case monitor_client::cached_request_class::general:
        consume_general_request();
        ret = true;
        break;
    case monitor_client::cached_request_class::internal:
        consume_internal_request();
        ret = true;
        break;
    default:
        break;
    }

    return ret;
}

pg::osd_info_t* monitor_client::get_pg_first_available_osd_info(int32_t pool_id, int32_t pg_id) {
    return get_pg_available_osd_info(pool_id, pg_id, -1);
}

pg::osd_info_t* monitor_client::get_pg_available_osd_info(
  int32_t pool_id,
  int32_t pg_id,
  int32_t excluded_osd_id) {
    auto it = _pg_map.pool_pg_map.find(pool_id);
    if (it == _pg_map.pool_pg_map.end()) {
        SPDK_ERRLOG("ERROR: Cant find the pg map of pool id %d\n", pool_id);
        return nullptr;
    }

    auto map_it = it->second.find(pg_id);
    if (map_it == it->second.end()) {
        SPDK_ERRLOG("ERROR: Cant find the pg map of pg id %d\n", pg_id);
        return nullptr;
    }

    decltype(_osd_map.data)::iterator osd_map_it{};
    for (auto osd_id : map_it->second->osds) {
        if (osd_id == excluded_osd_id) {
            continue;
        }
        osd_map_it = _osd_map.data.find(osd_id);
        if (osd_map_it == _osd_map.data.end()) {
            continue;
        }

        if (osd_map_it->second->isup and osd_map_it->second->isin) {
            return osd_map_it->second.get();
        }
    }

    return nullptr;
}

int monitor_client::get_pg_num(int32_t pool_id) {
    auto it = _pg_map.pool_pg_map.find(pool_id);
    if (it == _pg_map.pool_pg_map.end()) {
        SPDK_DEBUGLOG(mon, "_pg_map.pool_pg_map.size() is %lu\n", _pg_map.pool_pg_map.size());
        SPDK_ERRLOG("ERROR: Cant find this pg map of pool: %d\n", pool_id);
        return -1;
    }

    return it->second.size();
}

pg::osd_info_t* monitor_client::get_osd_info(const int32_t node_id) {
    auto it = _osd_map.data.find(node_id);
    if (it == _osd_map.data.end()) {
        return nullptr;
    }

    return it->second.get();
}

void monitor_client::send_leader_be_elected_notify_request(
  int32_t leader_id,
  uint64_t pool_id,
  uint64_t pg_id,
  std::vector<int32_t> osd_list,
  std::vector<int32_t> new_osd_list) {

    auto req = std::make_unique<msg::Request>();
    auto* leader_req = req->mutable_leader_be_elected_request();
    leader_req->set_leaderid(leader_id);
    leader_req->set_poolid(pool_id);
    leader_req->set_pgid(pg_id);
    for(int32_t osd_id : osd_list){
        leader_req->add_osdlist(osd_id);
    }
    for(int32_t new_osd_id : new_osd_list){
        leader_req->add_newosdlist(new_osd_id);
    }

    auto leader_cb = [](const response_status status, request_context*ctx){
        SPDK_DEBUGLOG(mon, "notify monitor (the leader has been elected).\n");
        if (status != response_status::ok) {
            SPDK_ERRLOG("notify monitor (the leader has been elected) failed\n");
        }
    };

    auto* req_ctx = new monitor_client::request_context{
      this, std::move(req), std::monostate{}, std::move(leader_cb)};
    enqueue_request(req_ctx);
}

void monitor_client::send_pg_member_change_finished_notify(
  int result,
  uint64_t pool_id,
  uint64_t pg_id,
  std::vector<int32_t> osd_list,
  on_response_callback_type&& cb) {
    auto req = std::make_unique<msg::Request>();
    auto* mem_req = req->mutable_pg_member_change_finish_request();
    mem_req->set_result(result);
    mem_req->set_poolid(pool_id);
    mem_req->set_pgid(pg_id);
    for(int32_t osd_id : osd_list){
        mem_req->add_osdlist(osd_id);
    }

    auto mem_cb = std::move(cb);
    if (!mem_cb) {
        mem_cb = [](const response_status status, request_context*ctx){
            SPDK_DEBUGLOG(mon, "notify monitor (change member of pg has been finished).\n");
            if (status != response_status::ok) {
                SPDK_ERRLOG("notify monitor (change member of pg has been finished) failed\n");
            }
        };
    }

    auto* req_ctx = new monitor_client::request_context{
      this, std::move(req), std::monostate{}, std::move(mem_cb)};
    enqueue_request(req_ctx);
}


}
