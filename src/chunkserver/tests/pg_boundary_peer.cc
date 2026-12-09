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

#include <array>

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
