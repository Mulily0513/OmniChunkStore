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

struct shard_revision {
    uint32_t _shard;
    int64_t _revision;
};

enum class osd_state {
    OSD_STARTING,
    OSD_ACTIVE,
    OSD_DOWN
};

namespace pg {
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
};
}

namespace observability {
struct cluster_io{
    uint64_t read_ios;
    uint64_t read_bytes;
    uint64_t write_ios;
    uint64_t write_bytes;
    int64_t  objects;
};
}
