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

#include <spdk/thread.h>
#include <memory>
#include <map>
#include <string>
#include <optional>
#include <functional>
#include <utility>

#include "runtime/utils.h"

namespace observability {
enum class io_operation { read, write };

struct cluster_io{
    uint64_t read_ios;
    uint64_t read_bytes;
    uint64_t write_ios;
    uint64_t write_bytes;
    int64_t  objects;
};
}

class data_statistics{
public:
    using report_function = std::function<void(std::map<std::string, observability::cluster_io>&)>;
    data_statistics();

    void stop(std::optional<std::function<void()>>&& cb) {
        spdk_poller_unregister(&_io_statistics_poller);
        _ios.clear();
        (cb.value())();
    }

    void set_reporter(report_function report){
        _report = std::move(report);
    }

    void add_data(observability::io_operation type,  std::string &pg_name, uint64_t bytes);
    void insert_data(observability::io_operation type,  std::string pg_name, uint64_t bytes) {
        if(type == observability::io_operation::read){
            auto it = _ios.find(pg_name);
            if(it != _ios.end()){
                it->second.read_ios++;
                it->second.read_bytes += bytes;
            }else{
                _ios[pg_name] = observability::cluster_io{.read_ios = 1, .read_bytes = bytes};
            }
        }else if(type == observability::io_operation::write){
            auto it = _ios.find(pg_name);
            if(it != _ios.end()){
                it->second.write_ios++;
                it->second.write_bytes += bytes;
            }else{
                _ios[pg_name] = observability::cluster_io{.write_ios = 1, .write_bytes = bytes};
            }
        }
    }

    void send_data_to_mon();
private:
    struct spdk_thread * _thread;
    report_function _report;
    std::map<std::string, observability::cluster_io> _ios;
    struct spdk_poller * _io_statistics_poller;
};

extern std::shared_ptr<data_statistics> g_data_statistics;
