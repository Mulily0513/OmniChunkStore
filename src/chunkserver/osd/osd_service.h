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

#include "transport/generated/chunkserver.pb.h"
#include "transport/generated/internal_osd.pb.h"
#include "runtime/simple_poller.h"
#include "runtime/err_num.h"
#include "pg/manager.h"
#include "mon_client.h"
#include "observability/metrics.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <vector>

struct ibv_mr;
struct ibv_pd;

class osd_service : public osd::rpc_service_osd,
                    public osd::internal_rpc_service_osd
{
public:
    using stat_complete = std::function<void(int, uint32_t)>;
    using list_entry = object_store::object_info;
    using list_complete = std::function<void(int, std::vector<list_entry>, bool)>;

    struct leader_endpoint {
        int state{0};
        int32_t leader_id{-1};
        std::string leader_addr{};
        int32_t leader_port{0};
    };

    struct write_ring_slot {
        void* data{nullptr};
        ::ibv_mr* mr{nullptr};
        uint32_t size{0};

        write_ring_slot() = default;
        write_ring_slot(const write_ring_slot&) = delete;
        write_ring_slot& operator=(const write_ring_slot&) = delete;
        write_ring_slot(write_ring_slot&& other) noexcept;
        write_ring_slot& operator=(write_ring_slot&& other) noexcept;
        ~write_ring_slot() noexcept;
    };

    struct write_ring_queue {
        uint64_t queue_id{0};
        uint64_t lease_us{0};
        uint32_t slot_size{0};
        std::string peer_address{};
        std::chrono::steady_clock::time_point lease_deadline{};
        std::vector<write_ring_slot> slots{};
    };

    osd_service(pg_manager *pm, std::shared_ptr<monitor_client> mon_cli)
        : _pm(pm), _monitor_client{mon_cli}, _write_ring_gc_poller{::spdk_get_thread()} {
        _write_ring_gc_poller.register_poller(
          poll_expired_write_rings, this, 1000ULL * 1000ULL, "osd_write_ring_gc");
    }

    void stop() noexcept {
        _write_ring_gc_poller.unregister_poller();
    }

    void process_write(google::protobuf::RpcController *controller,
                       const osd::write_request *request,
                       osd::write_reply *response,
                       google::protobuf::Closure *done) override
    {
        process<osd::write_request, osd::write_reply>(request, response, done);
    }

    void process_put(google::protobuf::RpcController*, const osd::put_request* request,
                     osd::write_reply* response, google::protobuf::Closure* done) override {
        process(request, response, done);
    }
    void process_immutable_replica(google::protobuf::RpcController*,
        const osd::immutable_replica_request*, osd::write_reply*, google::protobuf::Closure*) override;

    void process_read(google::protobuf::RpcController *controller,
                      const osd::read_request *request,
                      osd::read_reply *response,
                      google::protobuf::Closure *done) override
    {
        process<osd::read_request, osd::read_reply>(request, response, done, controller);
    }

    void process_delete(google::protobuf::RpcController *controller,
                        const osd::delete_request *request,
                        osd::delete_reply *response,
                        google::protobuf::Closure *done) override
    {
        process<osd::delete_request, osd::delete_reply>(request, response, done);
    }

    void process_stat(google::protobuf::RpcController *controller,
                      const osd::stat_request *request,
                      osd::stat_reply *response,
                      google::protobuf::Closure *done) override;

    void process_list(google::protobuf::RpcController *controller,
                      const osd::list_request *request,
                      osd::list_reply *response,
                      google::protobuf::Closure *done) override;

    void get_leader(google::protobuf::RpcController *controller,
                    const osd::get_leader_request *request,
                    osd::get_leader_reply *response,
                    google::protobuf::Closure *done) override;

    void process_stat(uint64_t pool_id,
                      uint64_t pg_id,
                      const std::string& object_name,
                      stat_complete done,
                      std::string traceparent = {});

    void process_list(uint64_t pool_id,
                      uint64_t pg_id,
                      const std::string& prefix,
                      const std::string& marker,
                      uint32_t limit,
                      list_complete done,
                      std::string traceparent = {});

    void process_rpc_bench(google::protobuf::RpcController *controller,
                           const osd::bench_request *request,
                           osd::bench_response *response,
                           google::protobuf::Closure *done) override;
    leader_endpoint resolve_pg_leader(uint64_t pool_id,
                                      uint64_t pg_id) const;
    void process_get_leader(google::protobuf::RpcController *controller,
                            const osd::pg_leader_request *request,
                            osd::pg_leader_response *response,
                            google::protobuf::Closure *done) override;

    void process_create_pg(google::protobuf::RpcController *controller,
                            const osd::create_pg_request *request,
                            osd::create_pg_response *response,
                            google::protobuf::Closure *done) override;

    void process_add_node(google::protobuf::RpcController* controller,
                         const osd::add_node_request* request,
                         osd::add_node_response* response,
                         google::protobuf::Closure* done) override {
        process<osd::add_node_request, osd::add_node_response>(request, response, done);
    }

    void process_remove_node(google::protobuf::RpcController* controller,
                         const osd::remove_node_request* request,
                         osd::remove_node_response* response,
                         google::protobuf::Closure* done) override {
        process<osd::remove_node_request, osd::remove_node_response>(request, response, done);
    }

    void process_change_nodes(google::protobuf::RpcController* controller,
                         const osd::change_nodes_request* request,
                         osd::change_nodes_response* response,
                         google::protobuf::Closure* done) override {
        process<osd::change_nodes_request, osd::change_nodes_response>(request, response, done);
    }

    void process_acquire_write_ring(google::protobuf::RpcController* controller,
                         const osd::acquire_write_ring_request* request,
                         osd::acquire_write_ring_response* response,
                         google::protobuf::Closure* done) override;

    void process_commit_ring_write(google::protobuf::RpcController* controller,
                         const osd::commit_ring_write_request* request,
                         osd::write_reply* response,
                         google::protobuf::Closure* done) override;

    template <typename request_type, typename reply_type>
    void process(const request_type *request, reply_type *response, google::protobuf::Closure *done,
                 google::protobuf::RpcController* controller = nullptr);

    void process_ring_write(
        std::unique_ptr<osd::write_request> request,
        osd::write_reply* response,
        google::protobuf::Closure* done);

private:
    std::shared_ptr<write_ring_queue> create_write_ring(
      ::ibv_pd* pd,
      std::string peer_address,
      uint32_t slot_count,
      uint32_t slot_size,
      uint64_t lease_us);

    std::shared_ptr<write_ring_queue> get_write_ring(uint64_t queue_id);

    std::shared_ptr<write_ring_queue> acquire_write_ring(
      ::ibv_pd* pd,
      const std::string& peer_address,
      uint32_t slot_count,
      uint32_t slot_size,
      uint64_t lease_us);

    static int poll_expired_write_rings(void* arg);
    int cleanup_expired_write_rings();

private:
    pg_manager *_pm;
    std::shared_ptr<monitor_client> _monitor_client{nullptr};
    utils::simple_poller _write_ring_gc_poller{};
    std::mutex _write_ring_mutex{};
    std::unordered_map<uint64_t, std::shared_ptr<write_ring_queue>> _write_rings{};
    std::unordered_map<std::string, uint64_t> _write_ring_owners{};
    std::atomic<uint64_t> _next_write_ring_id{1};
};

template<typename request_type, typename reply_type>
void osd_service::process(const request_type* request, reply_type* response, google::protobuf::Closure* done,
                         google::protobuf::RpcController* controller){
    const char* operation = "control";
    if constexpr (std::is_same_v<request_type, osd::write_request>) {
        operation = "write";
    } else if constexpr (std::is_same_v<request_type, osd::read_request>) {
        operation = "read";
    } else if constexpr (std::is_same_v<request_type, osd::delete_request>) {
        operation = "delete";
    }
    const auto dispatch_started = std::chrono::steady_clock::now();
    const auto observe_dispatch = [operation, dispatch_started](int result) {
        const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - dispatch_started).count();
        observability::observe_stage(operation, "rpc_dispatch", elapsed_us, result);
    };
    // Admission/queue intervals end BEFORE the handler runs. rpc_dispatch
    // also includes synchronous work in the handler, so it is not queue time.
    const auto observe_admission = [operation, request](const char* stage,
        std::chrono::steady_clock::time_point started, int result) {
        const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started).count();
        observability::observe_stage(operation, stage, us, result);
        if constexpr (std::is_same_v<request_type, osd::read_request>) {
            observability::observe_object_stage(operation, stage, request->length(), us, result);
        }
    };

    auto pool_id = request->pool_id();
    auto pg_id = request->pg_id();
    uint32_t shard_id;

    const bool found = _pm->get_pg_shard(pool_id, pg_id, shard_id);
    observe_admission("pg_lookup", dispatch_started, found ? 0 : err::RAFT_ERR_NOT_FOUND_PG);
    if(!found){
        SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
        response->set_state(err::RAFT_ERR_NOT_FOUND_PG);
        observe_dispatch(err::RAFT_ERR_NOT_FOUND_PG);
        done->Run();
        return;
    }

    const auto queued_at = std::chrono::steady_clock::now();
    auto dispatch_rc = _pm->get_shard().invoke_on(
      shard_id,
      [this, request, response, done, shard_id, observe_dispatch, observe_admission, queued_at, controller](){
        observe_admission("rpc_queue_wait", queued_at, 0);
        auto pg = _pm->get_mutable_pg(shard_id, request->pool_id(), request->pg_id());
        if (auto immutable = _pm->get_immutable_pg(shard_id, request->pool_id(), request->pg_id())) {
            if constexpr (std::is_same_v<request_type, osd::put_request>) {
                immutable->put(request, response, done);
            } else if constexpr (std::is_same_v<request_type, osd::read_request>) {
                immutable->read(request, response, done, controller);
            } else if constexpr (std::is_same_v<request_type, osd::delete_request>) {
                immutable->remove(request, response, done);
            } else {
                response->set_state(-ENOTSUP); done->Run();
            }
            observe_dispatch(0);
            return;
        }
        if(!pg){
            SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
            response->set_state(err::RAFT_ERR_NOT_FOUND_PG);
            observe_dispatch(err::RAFT_ERR_NOT_FOUND_PG);
            done->Run();
            return;
        }
        auto err_num = pg.request_status();
        if(err_num != err::E_SUCCESS){
            SPDK_WARNLOG("hand osd request for pg %lu.%lu in node %d failed: %s\n",
                               request->pool_id(), request->pg_id(), _pm->get_current_node_id(), err::string_status(err_num));
            response->set_state(err_num);
            observe_dispatch(err_num);
            done->Run();
            return;
        }

        if(!pg.has_state_machine()){
            SPDK_WARNLOG("not find pg %lu.%lu\n", request->pool_id(), request->pg_id());
            response->set_state(err::RAFT_ERR_NOT_FOUND_PG);
            observe_dispatch(err::RAFT_ERR_NOT_FOUND_PG);
            done->Run();
            return;
        }
        if constexpr (std::is_same_v<request_type, osd::put_request>) {
            response->set_state(-ENOTSUP); done->Run();
        } else {
            pg.process(request, response, done);
        }
        observe_dispatch(0);
      });
    if (dispatch_rc != 0) {
        SPDK_ERRLOG("failed to dispatch OSD request for pg %lu.%lu to shard %u: rc=%d\n",
                    request->pool_id(), request->pg_id(), shard_id, dispatch_rc);
        response->set_state(err::OSD_DOWN);
        observe_dispatch(dispatch_rc);
        done->Run();
    }
}
