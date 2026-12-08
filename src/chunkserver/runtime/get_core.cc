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

#include <sys/sysinfo.h>
#include <numa.h>
#include <vector>
#include <map>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <optional>
#include <iostream>
#include <string>
#include <cstdlib>
#include <unistd.h>
#include <sched.h>
#include <charconv>
#include <algorithm>
#include <sstream>

#include "get_core.h"

namespace utils {

int g_numa_node = -1;

static std::map<int, int> g_core_locks;

static std::string core_lock_dir() {
    const char *dir = std::getenv("OMNISTORE_CORE_LOCK_DIR");
    if (dir != nullptr && *dir != '\0') {
        return dir;
    }
    return "/var/tmp";
}

static std::string core_lock_path(int core) {
    return core_lock_dir() + "/spdk_core_lock_" + std::to_string(core);
}

static std::optional<int> configured_core() {
    const char *value = std::getenv("OMNISTORE_CORE_ID");
    if (value == nullptr || *value == '\0') {
        return std::nullopt;
    }

    try {
        std::size_t parsed = 0;
        int core = std::stoi(value, &parsed);
        if (parsed != std::string(value).size() || core < 0 || core >= MAX_CPU_CORES) {
            return std::nullopt;
        }
        return core;
    } catch (const std::exception &) {
        return std::nullopt;
    }
}

static std::vector<int> get_all_cores() {
    auto core_count = std::min(get_nprocs(), MAX_CPU_CORES);
    
    std::vector<int> cores;
    if(g_numa_node >= 0){
        if(numa_available() < 0){
            std::cerr << "The system does not support numa!" << std::endl;
        } else {
            struct bitmask *cpumask = numa_allocate_cpumask();
            numa_node_to_cpus(g_numa_node, cpumask);
            for(int  core = 0; core < core_count; core++){
                if(numa_bitmask_isbitset(cpumask, core)){
                    cores.push_back(core);
                }
            }
            numa_free_cpumask(cpumask);
            return std::move(cores);
        }
    }
    for(int core = 0; core < core_count; core++){
        cores.push_back(core);
    }

    return std::move(cores);
}

static bool claim_core(int core) {
    const auto path = core_lock_path(core);
    const int fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, S_IRUSR | S_IWUSR);
    if (fd < 0) return false;
    struct flock lock{};
    lock.l_type = F_WRLCK;
    lock.l_whence = SEEK_SET;
    if (fcntl(fd, F_SETLK, &lock) != 0) {
        close(fd);
        return false;
    }
    g_core_locks[core] = fd;
    return true;
}

static std::optional<std::vector<int>> claim_node_cores(const char* list, uint64_t count) {
    cpu_set_t affinity;
    if (sched_getaffinity(0, sizeof(affinity), &affinity) != 0) return std::nullopt;
    std::vector<int> cores;
    std::istringstream stream(list);
    for (std::string token; std::getline(stream, token, ','); ) {
        int core{};
        const auto [end, ec] = std::from_chars(token.data(), token.data() + token.size(), core);
        if (ec != std::errc{} || end != token.data() + token.size() ||
            core < 0 || core >= MAX_CPU_CORES || !CPU_ISSET(core, &affinity) ||
            (g_numa_node >= 0 && numa_node_of_cpu(core) != g_numa_node) ||
            std::find(cores.begin(), cores.end(), core) != cores.end() || !claim_core(core)) {
            return std::nullopt;
        }
        cores.push_back(core);
    }
    if (cores.size() != count) return std::nullopt;
    return cores;
}

static std::vector<int> get_free_core(int num) {
    std::vector<int> cores;
    for (const auto core : get_all_cores()) {
        if (static_cast<int>(cores.size()) >= num) break;
        if (claim_core(core)) cores.push_back(core);
    }
    return cores;
}

std::optional<std::string> get_core_mask(uint64_t num) {
    std::vector<int> cores;
    const auto dir = core_lock_dir();
    if (::mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST) return std::nullopt;
    if (const char* selected = std::getenv("OMNISTORE_NODE_CORES")) {
        auto claimed = claim_node_cores(selected, num);
        if (!claimed) return std::nullopt;
        cores = std::move(*claimed);
    } else if (auto first_core = configured_core(); first_core.has_value()) {
        cores.reserve(num);
        for (uint64_t i = 0; i < num; ++i) {
            cores.push_back(first_core.value() + static_cast<int>(i));
        }
    } else {
        cores = get_free_core(num);
    }
    if(cores.size() != num){
        std::cerr << "could not get valid core" << std::endl;
        return std::nullopt;
    }

    std::string core_mask = "[";
    for(uint64_t i = 0; i < cores.size(); i++) {
        if(i != 0)
            core_mask += ",";
        core_mask += std::to_string(cores[i]);
    }
    core_mask += "]"; 
    return   core_mask; 
}

void unclaim_cores() {
    for (auto [core, core_fd] : g_core_locks) {
        if(core_fd != -1) {
			close(core_fd);

			g_core_locks[core] = -1;
		}
	}
}

int get_numa_node(){
    return numa_max_node();
}

}
