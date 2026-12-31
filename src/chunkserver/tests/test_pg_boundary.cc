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
#include "pg/manager.h"
#include "runtime/core_sharded.h"

#include <type_traits>
#include <utility>
#include <cstdio>

template<class T, class = void>
struct is_complete : std::false_type {};

template<class T>
struct is_complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};

namespace monitor { class monitor_client; }
class object_store;
class raft_server_t;
class pg_group_t;
class chunk_state_machine;
struct disk_log;

// PG exposes neither its mutable Raft internals nor the control-plane client.
static_assert(!is_complete<monitor::monitor_client>::value);
static_assert(!is_complete<raft_server_t>::value);
static_assert(!is_complete<object_store>::value);
static_assert(std::is_same_v<pg_manager::list_entry, pg::object_list_entry>);
static_assert(!is_complete<pg_group_t>::value);
static_assert(!is_complete<chunk_state_machine>::value);
static_assert(!is_complete<disk_log>::value);
static_assert(!is_complete<mutable_pg>::value);
static_assert(!is_complete<immutable::pg>::value);
static_assert(!is_complete<pg_lifecycle>::value);

template<class T>
constexpr bool exposes_raw_pg = requires(T& manager) { manager.get_pg(0, 0, 0); };

static_assert(!exposes_raw_pg<pg_manager>);
template<class T>
constexpr bool exposes_routing = requires(T& manager) { manager.get_shard(); };
static_assert(!exposes_routing<pg_manager>);

template<class T>
constexpr bool exposes_cross_shard_lookup = requires(T& manager) { manager.local(0); };
static_assert(!exposes_cross_shard_lookup<pg_manager>);

template<class T>
constexpr bool owns_replication_service = requires(T& manager) { manager.make_replication_service(); };
static_assert(!owns_replication_service<pg_manager>);

const void* core_registry_peer_address();
bool restored_joint_configuration_uses_shared_progress();
bool rejected_queued_requests_release_object_lock_once();
bool recovery_read_flag_defaults_false_and_toggles();

int main() {
    if (&g_core_sharded != core_registry_peer_address()) {
        std::fputs("core_sharded registry is duplicated across translation units\n", stderr);
        return 1;
    }
    if (!restored_joint_configuration_uses_shared_progress()) {
        std::fputs("restored joint quorum must use one replication progress per peer and send once\n", stderr);
        return 1;
    }
    if (!rejected_queued_requests_release_object_lock_once()) {
        std::fputs("queued request released synchronously must not be woken twice\n", stderr);
        return 1;
    }
    if (!recovery_read_flag_defaults_false_and_toggles()) {
        std::fputs("raft_node recovery_read_in_flight state broken\n", stderr);
        return 1;
    }
    return 0;
}
