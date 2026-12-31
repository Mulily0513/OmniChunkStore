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
#include "runtime/core_sharded.h"
#include "pg/mutable/raftgroup/configuration_manager.h"

#include "pg/mutable/chunk_state_machine.h"
#include <array>

SPDK_LOG_REGISTER_COMPONENT(osd)

// A separate translation unit catches accidental per-file runtime registries.
const void* core_registry_peer_address() {
    return &g_core_sharded;
}

bool restored_joint_configuration_uses_shared_progress() {
    const auto endpoint = [](raft_node_id_t id) {
        raft_node_info info;
        info.set_node_id(id);
        return info;
    };

    raft_nodes peers;
    node_configuration joint(8, 2, {endpoint(1), endpoint(4), endpoint(5)},
                             {endpoint(1), endpoint(2), endpoint(3)});
    peers.update_with_node_configuration(joint);
    auto shared_peer = peers.get_node(1);
    if (!shared_peer || peers.get_new_node(1) != shared_peer)
        return false;
    raft::core core;
    core.restore_log_tail(8);
    if (core.advance_replication(1, shared_peer->progress(), raft::replication_reply::accepted,
                                 1, 8, false, false) != raft::replication_action::check_commit)
        return false;
    if (peers.get_new_node(1)->raft_node_get_match_idx() != 8 ||
        peers.size() != 3 || peers.new_node_size() != 3)
        return false;

    std::array<unsigned, 6> sends{};
    peers.for_all_node([&sends](const auto& peer) {
        ++sends.at(peer->raft_node_get_id());
    });
    if (sends != std::array<unsigned, 6>{0, 1, 1, 1, 1, 1})
        return false;

    node_configuration final_config(9, 2, {}, {endpoint(1), endpoint(4), endpoint(5)});
    peers.update_with_node_configuration(final_config);
    return peers.get_node(1) == shared_peer && shared_peer->raft_node_get_match_idx() == 8 &&
           peers.new_node_size() == 0;
}

bool rejected_queued_requests_release_object_lock_once() {
    struct completion final : utils::context {
        explicit completion(std::function<void()> action) : action(std::move(action)) {}
        void complete(int) override { action(); }
        void finish(int) override {}
        std::function<void()> action;
    };

    lock_manager<op_type_excl_lock<object_operation>> locks;
    const std::string object = "object";
    std::vector<int> completed;
    completion reader([&] { completed.push_back(0); });
    completion writer([&] {
        completed.push_back(1);
        if (completed.size() == 2)
            locks.unlock(object, object_operation::WRITE);
    });
    completion queued_reader([&] {
        completed.push_back(2);
        locks.unlock(object, object_operation::READ);
    });
    locks.lock(object, object_operation::READ, &reader);
    locks.lock(object, object_operation::WRITE, &writer);
    locks.lock(object, object_operation::READ, &queued_reader);
    if (completed != std::vector<int>{0})
        return false;
    locks.unlock(object, object_operation::READ);
    completion next([&] { completed.push_back(3); });
    locks.lock(object, object_operation::WRITE, &next);
    locks.unlock(object, object_operation::WRITE);
    return completed == std::vector<int>{0, 1, 2, 3};
}

bool recovery_read_flag_defaults_false_and_toggles() {
    raft_node_info info;
    info.set_node_id(2);
    raft_node node(info);
    if (node.recovery_read_in_flight())
        return false;
    node.set_recovery_read_in_flight(true);
    if (!node.recovery_read_in_flight())
        return false;
    node.set_recovery_read_in_flight(false);
    return !node.recovery_read_in_flight();
}
