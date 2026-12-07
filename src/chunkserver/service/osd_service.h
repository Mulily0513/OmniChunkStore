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
#include "transport/rdma/write_ring.h"
#include "pg/manager.h"

#include <memory>
#include <string>
namespace monitor { class monitor_client; }

class osd_service : public osd::rpc_service_osd,
                    public osd::internal_rpc_service_osd
{
public:
    struct leader_endpoint {
        int state{0};
        int32_t leader_id{-1};
        std::string leader_addr{};
        int32_t leader_port{0};
    };

    osd_service(pg_manager* pm, std::shared_ptr<monitor::monitor_client> mon_cli)
        : _pm(pm), _monitor_client(std::move(mon_cli)) {}

    void stop() noexcept { _write_rings.stop(); }

    void process_write(google::protobuf::RpcController *controller,
                       const osd::write_request *request,
                       osd::write_reply *response,
                       google::protobuf::Closure *done) override
    {
        _pm->process(request, response, done);
    }

    void process_put(google::protobuf::RpcController*, const osd::put_request* request,
                     osd::write_reply* response, google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }
    void process_immutable_replica(google::protobuf::RpcController*,
        const osd::immutable_replica_request*, osd::write_reply*, google::protobuf::Closure*) override;

    void process_read(google::protobuf::RpcController *controller,
                      const osd::read_request *request,
                      osd::read_reply *response,
                      google::protobuf::Closure *done) override
    {
        _pm->process(request, response, done, controller);
    }

    void process_delete(google::protobuf::RpcController *controller,
                        const osd::delete_request *request,
                        osd::delete_reply *response,
                        google::protobuf::Closure *done) override
    {
        _pm->process(request, response, done);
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
        _pm->process(request, response, done);
    }

    void process_remove_node(google::protobuf::RpcController* controller,
                         const osd::remove_node_request* request,
                         osd::remove_node_response* response,
                         google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }

    void process_change_nodes(google::protobuf::RpcController* controller,
                         const osd::change_nodes_request* request,
                         osd::change_nodes_response* response,
                         google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }

    void process_acquire_write_ring(google::protobuf::RpcController* controller,
                         const osd::acquire_write_ring_request* request,
                         osd::acquire_write_ring_response* response,
                         google::protobuf::Closure* done) override;

    void process_commit_ring_write(google::protobuf::RpcController* controller,
                         const osd::commit_ring_write_request* request,
                         osd::write_reply* response,
                         google::protobuf::Closure* done) override;

private:
    pg_manager* _pm;
    std::shared_ptr<monitor::monitor_client> _monitor_client;
    msg::rdma::write_ring_registry _write_rings;
};
