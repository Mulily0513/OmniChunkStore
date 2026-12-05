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
#include <memory>
class pg_manager;
class raft_server_t;
class chunk_state_machine;

// A policy handle to an existing Mutable PG, with no per-request allocation.
class mutable_pg {
public:
    explicit operator bool() const { return bool(_raft); }
    bool has_state_machine() const { return bool(_machine); }
    int request_status() const;
    int leader_id() const;
    int identity_for_diagnostics() const;
    int stat(const std::string& object_name, uint32_t* size);
    int list(const std::string& prefix, const std::string& marker, uint32_t limit,
             std::vector<object_store::object_info>* entries, bool* has_more);
    void process(const osd::write_request*, osd::write_reply*, google::protobuf::Closure*);
    void process(const osd::read_request*, osd::read_reply*, google::protobuf::Closure*);
    void process(const osd::delete_request*, osd::delete_reply*, google::protobuf::Closure*);
    void process(const osd::add_node_request*, osd::add_node_response*, google::protobuf::Closure*);
    void process(const osd::remove_node_request*, osd::remove_node_response*, google::protobuf::Closure*);
    void process(const osd::change_nodes_request*, osd::change_nodes_response*, google::protobuf::Closure*);
private:
    friend class pg_manager;
    mutable_pg(pg_manager* manager, std::shared_ptr<raft_server_t> raft,
               std::shared_ptr<chunk_state_machine> machine);
    pg_manager* _manager;
    std::shared_ptr<raft_server_t> _raft;
    std::shared_ptr<chunk_state_machine> _machine;
};
