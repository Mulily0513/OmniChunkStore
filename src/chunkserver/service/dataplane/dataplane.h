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
#include "transport/rpc/server.h"
#include "pg/manager.h"

#include <array>
#include <memory>
#include <string>
class controlplane;

class dataplane : public osd::rpc_service_osd,
                    public osd::internal_rpc_service_osd,
                    public rpc_service_raft
{
public:
    dataplane(pg_manager* pm, const std::shared_ptr<controlplane>&, msg::rpc_server&);


    std::array<google::protobuf::Service*, 3> services() noexcept {
        return {static_cast<rpc_service_raft*>(this), static_cast<osd::rpc_service_osd*>(this),
                static_cast<osd::internal_rpc_service_osd*>(this)};
    }

    void append_entries(google::protobuf::RpcController*, const msg_appendentries_t* request,
              msg_appendentries_response_t* response, google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }
    void vote(google::protobuf::RpcController*, const msg_requestvote_t* request,
              msg_requestvote_response_t* response, google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }
    void snapshot_check(google::protobuf::RpcController*, const snapshot_check_request* request,
              snapshot_check_response* response, google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }
    void install_snapshot(google::protobuf::RpcController*, const installsnapshot_request* request,
              installsnapshot_response* response, google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }
    void timeout_now(google::protobuf::RpcController*, const timeout_now_request* request,
              timeout_now_response* response, google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }
    void heartbeat(google::protobuf::RpcController*, const heartbeat_request* request,
              heartbeat_response* response, google::protobuf::Closure* done) override {
        _pm->process(request, response, done);
    }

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
                         google::protobuf::Closure* done) override;

    void process_remove_node(google::protobuf::RpcController* controller,
                         const osd::remove_node_request* request,
                         osd::remove_node_response* response,
                         google::protobuf::Closure* done) override;

    void process_change_nodes(google::protobuf::RpcController* controller,
                         const osd::change_nodes_request* request,
                         osd::change_nodes_response* response,
                         google::protobuf::Closure* done) override;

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
    std::shared_ptr<controlplane> _controlplane;
    msg::rpc_server& _server;
    template<class Reply>
    void reply_leader(uint64_t pool, uint64_t pg, Reply*, google::protobuf::Closure*);
};
