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

#pragma once
#include <google/protobuf/stubs/callback.h>
#include <chrono>
#include <concepts>

#include "transport/rpc/connect_cache.h"
#include "transport/generated/raft_msg.pb.h"
#include "transport/rpc/rpc_controller.h"
#include "error.h"
#include "runtime/core_sharded.h"
#include "runtime/utils.h"
#include "observability/metrics.h"
#include "observability/tracing.h"

class raft_server_t;
class raft_client_protocol;
bool raft_can_receive_reply(raft_server_t&);
bool raft_owns_snapshot_reply(const raft_server_t& raft, int32_t target, uint64_t generation);
void raft_fail_snapshot_transfer(raft_server_t& raft, int32_t target, uint64_t generation);
bool raft_owns_vote_reply(const raft_server_t& raft, int64_t term, bool prevote,
                          uint64_t generation);
bool raft_owns_append_reply(const raft_server_t& raft, int64_t request_term);

void process_appendentries_response(raft_server_t *raft, msg_appendentries_response_t* response,
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id,
        const msg_appendentries_t& request);
void process_requestvote_response(raft_server_t *raft, msg_requestvote_response_t* response,
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id);
void process_timeout_now_response(raft_server_t *raft, timeout_now_response* response,
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id);
void process_snapshot_check_response(raft_server_t *raft, snapshot_check_response* response,
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id);
void process_installsnapshot_response(raft_server_t *raft, installsnapshot_response* response,
        msg::rpc_controller *clr, int32_t target_node_id, raft_client_protocol* rcp, uint32_t shard_id);

void process_disconnect_rpc(raft_client_protocol* rcp, raft_server_t *raft, uint32_t shard_id, int32_t target_node_id);

template<typename req_type, typename rsp_type>
concept msg_type_valid = (
  (std::is_same_v<req_type, msg_appendentries_t> && std::is_same_v<rsp_type, msg_appendentries_response_t>)
  || (std::is_same_v<req_type, msg_requestvote_t> && std::is_same_v<rsp_type, msg_requestvote_response_t>)
  || (std::is_same_v<req_type, timeout_now_request> && std::is_same_v<rsp_type, timeout_now_response>)
  || (std::is_same_v<req_type, snapshot_check_request> && std::is_same_v<rsp_type, snapshot_check_response>)
  || (std::is_same_v<req_type, installsnapshot_request> && std::is_same_v<rsp_type, installsnapshot_response>)
);

template<typename request_type, typename response_type>
requires msg_type_valid<request_type, response_type>
class common_msg_source{
public:
    common_msg_source(request_type* request,
            std::weak_ptr<raft_server_t> raft,
            int32_t target_node_id,
            uint32_t shard_id,
            raft_client_protocol* rcp, uint64_t generation = 0)
    : _request(request)
    , _raft(std::move(raft))
    , _target_node_id(target_node_id)
    , _shard_id(shard_id)
    , _rcp(rcp)
    , _request_generation(generation)
    , _started_at(std::chrono::steady_clock::now())
    , _span(observability::tracing::start_client_span(rpc_operation<request_type>())) {}

    ~common_msg_source(){
        if(_request)
            delete _request;
    }

    void process_msg_response(raft_server_t* raft, msg_appendentries_response_t* response, msg::rpc_controller *clr){
        if (!raft_owns_append_reply(*raft, _request->term()))
            return;
        process_appendentries_response(raft, response, clr, _target_node_id, _rcp, _shard_id, *_request);
    }
    void process_msg_response(raft_server_t* raft, msg_requestvote_response_t* response, msg::rpc_controller *clr){
        if (!raft_owns_vote_reply(*raft, _request->term(), _request->prevote(), _request_generation) ||
            (!clr->Failed() && response->node_id() != _target_node_id))
            return;
        process_requestvote_response(raft, response, clr, _target_node_id, _rcp, _shard_id);
    }
    void process_msg_response(raft_server_t* raft, timeout_now_response* response, msg::rpc_controller *clr){
        process_timeout_now_response(raft, response, clr, _target_node_id, _rcp, _shard_id);
    }
    void process_msg_response(raft_server_t* raft, snapshot_check_response* response, msg::rpc_controller *clr){
        if (!raft_owns_snapshot_reply(*raft, _target_node_id, _request_generation))
            return;
        if (clr->Failed() || response->node_id() != _target_node_id) {
            raft_fail_snapshot_transfer(*raft, _target_node_id, _request_generation);
            return;
        }
        process_snapshot_check_response(raft, response, clr, _target_node_id, _rcp, _shard_id);
    }
    void process_msg_response(raft_server_t* raft, installsnapshot_response* response, msg::rpc_controller *clr){
        if (!raft_owns_snapshot_reply(*raft, _target_node_id, _request_generation))
            return;
        if (clr->Failed() || response->node_id() != _target_node_id) {
            raft_fail_snapshot_transfer(*raft, _target_node_id, _request_generation);
            return;
        }
        process_installsnapshot_response(raft, response, clr, _target_node_id, _rcp, _shard_id);
    }

    void process_response(){
        auto& core_shard = core_sharded::get_core_sharded();
        const auto dispatch_rc = core_shard.invoke_on(
          _shard_id,
          [this](){
            const auto result = ctrlr.Failed() ? err::PEER_NOT_CONNECTED : err::E_SUCCESS;
            _span.set_error(result);
            _span.end();
            if constexpr (std::is_same_v<request_type, msg_appendentries_t>) {
                observability::observe_stage(
                  "raft", "appendentries_rpc",
                  std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - _started_at).count(),
                  result);
            }
            if (auto raft = _raft.lock(); raft && raft_can_receive_reply(*raft)) {
                process_msg_response(raft.get(), &response, &ctrlr);
            }
            delete this;
          }
        );
        if (dispatch_rc) delete this;
    }

    msg::rpc_controller ctrlr;
    response_type response;
private:
    template<typename message_type>
    static constexpr const char* rpc_operation() noexcept {
        if constexpr (std::is_same_v<message_type, msg_appendentries_t>) {
            return "raft.appendentries";
        } else if constexpr (std::is_same_v<message_type, msg_requestvote_t>) {
            return "raft.vote";
        } else if constexpr (std::is_same_v<message_type, timeout_now_request>) {
            return "raft.timeout_now";
        } else if constexpr (std::is_same_v<message_type, snapshot_check_request>) {
            return "raft.snapshot_check";
        } else {
            return "raft.install_snapshot";
        }
    }

    request_type* _request;
    std::weak_ptr<raft_server_t> _raft;
    int32_t _target_node_id;
    uint32_t _shard_id;
    raft_client_protocol* _rcp;
    uint64_t _request_generation;
    std::chrono::steady_clock::time_point _started_at;
    observability::tracing::Span _span{};
};

class pg_group_t;
class heartbeat_source{
public:
    heartbeat_source(heartbeat_request* request, std::vector<std::weak_ptr<raft_server_t>> targets, uint32_t shard_id,
            int32_t target_node_id, raft_client_protocol* rcp)
    : _request(request)
    , _targets(std::move(targets))
    , _shard_id(shard_id)
    , _target_node_id(target_node_id)
    , _rcp(rcp){}

    ~heartbeat_source(){
        if(_request)
            delete _request;
    }

    void process_response();

    msg::rpc_controller ctrlr;
    heartbeat_response response;
private:
    heartbeat_request* _request;
    std::vector<std::weak_ptr<raft_server_t>> _targets;
    uint32_t _shard_id;
    int32_t _target_node_id;
    raft_client_protocol* _rcp;
};

class raft_client_protocol{
public:
    raft_client_protocol(std::shared_ptr<connect_cache> conn_cache)
    : _cache(conn_cache)
    , _shard_cores(core_sharded::get_shard_cores())
    , _shard(core_sharded::get_core_sharded()) {}

    void create_connect(
      int node_id,
      uint32_t shard_id,
      std::string address,
      int port,
      std::function<void(void*, int)> cb) {
        if(shard_id >= _shard_cores.size()){
            cb(nullptr, err::E_SUCCESS);
            return;
        }
        auto ctx = new utils::switch_core_context{.cb_fn = std::move(cb), .arg = nullptr, .thread = spdk_get_thread(), .serror = 0};
        _shard.invoke_on(shard_id, [this, node_id, address, port, shard_id, ctx] () {
            SPDK_INFOLOG(
              pg_group,
              "create connect to node %d (address %s, port %d) in core %u, shard %u\n",
              node_id, address.c_str(), port, _shard_cores[shard_id], shard_id);
            _cache->create_connect(
              shard_id, node_id, address, port,
              [this, shard_id, node_id, address, port, ctx] (bool is_ok, msg::rpc_connection*) {
                  if (not is_ok) {
                      SPDK_ERRLOG(
                        "create connect to node %d (address %s, port %d) in core %u failed\n",
                        node_id, address.c_str(), port, _shard_cores[shard_id]);

                    utils::switch_core_func(ctx, err::PG_OPERATION_FAILED);
                    return;
                  }
                  utils::switch_core_func(ctx, err::E_SUCCESS);
              });
        });
    }

    void remove_connect(uint32_t shard_id, int node_id, utils::complete_fun&& conn_cb) {
        if(shard_id >= _shard_cores.size()){
            conn_cb(nullptr, 0);
            return;
        }

        auto ctx = new utils::switch_core_context{.cb_fn = std::move(conn_cb), .arg = nullptr, .thread = spdk_get_thread(), .serror = 0};
        utils::multi_complete *complete = new utils::multi_complete(1, 1, utils::switch_core_func, ctx);
        _shard.invoke_on(
          shard_id,
          [this, node_id, shard_id, complete]()
          {
            SPDK_INFOLOG(pg_group, "remove connect to node %d in shard %u\n", node_id, shard_id);

            _cache->remove_connect(
              shard_id, node_id,
              [complete](bool ok) {
                  complete->complete(ok ? err::E_SUCCESS : err::PG_OPERATION_FAILED);
                  }
            );
          });
    }

    int send_appendentries(raft_server_t *raft, int32_t target_node_id, msg_appendentries_t* request);
    int send_create_pg(
      int32_t target_node_id,
      uint64_t pool_id,
      uint64_t pg_id,
      int64_t revision_id,
      std::function<void(int)> cb);
    int send_vote(raft_server_t *raft, int32_t target_node_id, msg_requestvote_t *request);
    int send_heartbeat(int32_t target_node_id, std::unique_ptr<heartbeat_request> request,
                       std::vector<std::weak_ptr<raft_server_t>> targets);
    int send_timeout_now(raft_server_t *raft, int32_t target_node_id, timeout_now_request* request);
    int send_snapshot_check(raft_server_t *raft, int32_t target_node_id, snapshot_check_request *request);
    int send_install_snapshot(raft_server_t *raft, int32_t target_node_id, installsnapshot_request *request);


private:
    uint32_t _get_shard_id(){
        auto core_id = spdk_env_get_current_core();
        uint32_t shard_id = 0;

        for(shard_id = 0; shard_id < _shard_cores.size(); shard_id++){
            if(_shard_cores[shard_id] == core_id){
                break;
            }
        }
        return shard_id;
    }

    std::shared_ptr<connect_cache> _cache;
    std::vector<uint32_t> _shard_cores;
    core_sharded &_shard;
};
