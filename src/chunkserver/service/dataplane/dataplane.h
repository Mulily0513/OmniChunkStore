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
#include "transport/generated/raft_msg.pb.h"

#include <array>
#include <memory>
#include <string>
class pg_manager;
namespace msg { class rpc_server; }

class dataplane : public osd::rpc_service_osd,
                    public osd::internal_rpc_service_osd,
                    public rpc_service_raft
{
public:
    dataplane(pg_manager* pm, msg::rpc_server&);


    std::array<google::protobuf::Service*, 3> services() noexcept {
        return {static_cast<rpc_service_raft*>(this), static_cast<osd::rpc_service_osd*>(this),
                static_cast<osd::internal_rpc_service_osd*>(this)};
    }

    void append_entries(google::protobuf::RpcController*, const msg_appendentries_t* request,
              msg_appendentries_response_t* response, google::protobuf::Closure* done) override;
    void vote(google::protobuf::RpcController*, const msg_requestvote_t* request,
              msg_requestvote_response_t* response, google::protobuf::Closure* done) override;
    void snapshot_check(google::protobuf::RpcController*, const snapshot_check_request* request,
              snapshot_check_response* response, google::protobuf::Closure* done) override;
    void install_snapshot(google::protobuf::RpcController*, const installsnapshot_request* request,
              installsnapshot_response* response, google::protobuf::Closure* done) override;
    void timeout_now(google::protobuf::RpcController*, const timeout_now_request* request,
              timeout_now_response* response, google::protobuf::Closure* done) override;
    void heartbeat(google::protobuf::RpcController*, const heartbeat_request* request,
              heartbeat_response* response, google::protobuf::Closure* done) override;

    void process_write(google::protobuf::RpcController *controller,
                       const osd::write_request *request,
                       osd::write_reply *response,
                       google::protobuf::Closure *done) override;

    void process_native_chunk(google::protobuf::RpcController*,
        const osd::native_chunk_request*, osd::native_chunk_reply*, google::protobuf::Closure*) override;

    void lookup_leader(google::protobuf::RpcController*, const osd::lookup_leader_request*,
                       osd::lookup_leader_reply*, google::protobuf::Closure*) override;

    void process_read(google::protobuf::RpcController *controller,
                      const osd::read_request *request,
                      osd::read_reply *response,
                      google::protobuf::Closure *done) override;

    void process_delete(google::protobuf::RpcController *controller,
                        const osd::delete_request *request,
                        osd::delete_reply *response,
                        google::protobuf::Closure *done) override;

    void process_stat(google::protobuf::RpcController *controller,
                      const osd::stat_request *request,
                      osd::stat_reply *response,
                      google::protobuf::Closure *done) override;

    void process_list(google::protobuf::RpcController *controller,
                      const osd::list_request *request,
                      osd::list_reply *response,
                      google::protobuf::Closure *done) override;

    void process_rpc_bench(google::protobuf::RpcController *controller,
                           const osd::bench_request *request,
                           osd::bench_response *response,
                           google::protobuf::Closure *done) override;

    void process_acquire_write_ring(google::protobuf::RpcController* controller,
                         const osd::acquire_write_ring_request* request,
                         osd::acquire_write_ring_response* response,
                         google::protobuf::Closure* done) override;

    void process_commit_ring_write(google::protobuf::RpcController* controller,
                         const osd::commit_ring_write_request* request,
                         osd::write_reply* response,
                         google::protobuf::Closure* done) override;

    void process_migration_read(google::protobuf::RpcController*, const osd::migration_read_request*,
                                osd::migration_read_reply*, google::protobuf::Closure*) override;

private:
    pg_manager* _pm;
    msg::rpc_server& _server;
};
