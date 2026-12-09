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
#include "raft_types.h"
#include "transport/generated/raft_msg.pb.h"
#include "runtime/utils.h"
#include "spdk/thread.h"
#include "localstore/objectstore/object_store.h"
#include "localstore/core/blob_manager.h"

using stm_complete = std::function<void (void *, int)>;

class state_machine{
public:
    state_machine()
    : _store(global_blobstore(core_sharded::get_core_sharded().this_shard_id()), global_io_channel(core_sharded::get_core_sharded().this_shard_id())) {}

    virtual ~state_machine() = default;

    struct request_hooks {
        std::function<void(std::shared_ptr<raft_entry_t>, utils::context*)> propose;
        std::function<int()> read_status;
        std::function<bool()> is_leader;
    };

    void set_request_hooks(request_hooks hooks) { _requests = std::move(hooks); }

    virtual void apply(std::shared_ptr<raft_entry_t> entry, utils::context *complete) = 0;

    bool raft_is_leader() const { return _requests.is_leader && _requests.is_leader(); }
    object_store* get_object_store(){
        return &_store;
    }

    std::string& get_pg_name() { return _pg_name; }

    void set_pg(std::string pg_name) {
        _store.set_pg(pg_name);
        _pg_name = std::move(pg_name);
    }

    void load_object(object_store::container objects){
        _store.load(std::move(objects));
    }

private:
    std::string _pg_name;

protected:
    request_hooks _requests;
    object_store _store;
};
