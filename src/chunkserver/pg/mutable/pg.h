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
#include "localstore/objectstore/object_store.h"
#include "transport/generated/chunkserver.pb.h"
#include "transport/generated/internal_osd.pb.h"
#include "transport/generated/raft_msg.pb.h"
#include <memory>
#include "runtime/utils.h"
#include "pg/types.h"
class connect_cache;
class raft_server_t;
class chunk_state_machine;

// A policy handle to an existing Mutable PG, with no per-request allocation.
class mutable_pg {
public:
    mutable_pg(uint32_t shard, std::shared_ptr<connect_cache>, std::shared_ptr<raft_server_t>,
               std::shared_ptr<chunk_state_machine>);
    void activate();
    void stop(std::function<void(int)>);
    void destroy(utils::complete_fun, void*);
    void refresh_endpoints(const std::vector<pg::osd_info_t>&);
    void change_membership(const std::vector<pg::osd_info_t>&, utils::context*);
    int peer_status() const;
    pg::pg_info_type recovery_info() const;
    int request_status() const;
    int leader_id() const;
    int stat(const std::string& object_name, uint32_t* size);
    int list(const std::string& prefix, const std::string& marker, uint32_t limit,
             std::vector<object_store::object_info>* entries, bool* has_more);
    void process(const osd::write_request*, osd::write_reply*, google::protobuf::Closure*);
    void process(const osd::read_request*, osd::read_reply*, google::protobuf::Closure*);
    void process(const osd::delete_request*, osd::delete_reply*, google::protobuf::Closure*);
    void process(const osd::add_node_request*, osd::add_node_response*, google::protobuf::Closure*);
    void process(const osd::remove_node_request*, osd::remove_node_response*, google::protobuf::Closure*);
    void process(const osd::change_nodes_request*, osd::change_nodes_response*, google::protobuf::Closure*);
    void handle(const msg_appendentries_t*, msg_appendentries_response_t*, google::protobuf::Closure*);
    void handle(const msg_requestvote_t*, msg_requestvote_response_t*, google::protobuf::Closure*);
    void handle(const snapshot_check_request*, snapshot_check_response*, google::protobuf::Closure*);
    void handle(const installsnapshot_request*, installsnapshot_response*, google::protobuf::Closure*);
    void handle(const timeout_now_request*, timeout_now_response*, google::protobuf::Closure*);
    void handle_heartbeat(const heartbeat_metadata&, msg_appendentries_t&,
                          msg_appendentries_response_t*, utils::context*);
private:
    uint32_t _shard;
    std::shared_ptr<connect_cache> _connections;
    std::shared_ptr<raft_server_t> _raft;
    std::shared_ptr<chunk_state_machine> _machine;
};
