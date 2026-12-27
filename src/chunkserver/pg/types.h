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
#include "transport/endpoint.h"
#include <cstdio>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

inline std::string pg_id_to_name(uint64_t pool_id, uint64_t pg_id){
    char name[128];

    snprintf(name, sizeof(name), "%lu.%lu", pool_id, pg_id);
    return name;
}

enum class osd_state {
    OSD_STARTING,
    OSD_ACTIVE,
    OSD_DOWN
};

namespace pg {
enum class storage_policy { mutable_raft, immutable_all, immutable_quorum, ec_2_1, ec_4_2, ec_8_2 };

inline constexpr storage_policy ec_policy(uint32_t data, uint32_t parity) {
    if (data == 2 && parity == 1) return storage_policy::ec_2_1;
    if (data == 4 && parity == 2) return storage_policy::ec_4_2;
    if (data == 8 && parity == 2) return storage_policy::ec_8_2;
    return storage_policy::mutable_raft;
}

inline constexpr uint64_t fixed_placement_epoch = 1;
inline constexpr uint32_t default_repair_interval_ms = 100;
struct migration_grant {
    uint64_t target_epoch;
    std::vector<int32_t> targets;
    std::string permit;
};

struct object_list_entry {
    std::string object_name;
    uint32_t size{0};
};

struct core_shard_map {
    uint32_t port;
    uint32_t core_id;
    uint32_t shard_id;
    std::vector<msg::endpoint> endpoints{};
};

struct osd_info_t
{
	int node_id;
	bool isin;
	bool isup;
	bool ispendingcreate;
    std::map<uint32_t, core_shard_map> sharded_ports;
	std::string address;
};

struct pg_info_type {
    uint64_t pg_id{0};
    int64_t   version{0};
    bool      active{false};
    std::vector<int> osds{};
    uint32_t shard{};
    bool immutable{};
    storage_policy policy{storage_policy::mutable_raft};
    uint64_t placement_epoch{};
};
}
