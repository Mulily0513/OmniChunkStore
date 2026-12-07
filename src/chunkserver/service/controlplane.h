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

#include "pg/types.h"
#include "service/monitor_client.h"
#include "pg/events.h"
#include "observability/data_statistics.h"

class pg_manager;

class controlplane : public monitor::monitor_client {
public:
    controlplane(
      const std::vector<monitor::monitor_client::endpoint>& endpoints,
      std::shared_ptr<pg_manager> pm,
      int osd_id,
      const size_t max_fail,
      const bool auto_reconnect,
      const std::chrono::system_clock::duration dur)
    : monitor::monitor_client(endpoints, std::nullopt, osd_id, max_fail, auto_reconnect, dur)
    , _pm(pm) {}

    void emplace_osd_boot_request(
      const int,
      const std::string&,
      const std::map<uint32_t, pg::core_shard_map>&,
      const std::string&,
      const int64_t,
      const uint32_t,
      const std::string&,
      on_response_callback_type&&);

    void set_pg_manager(std::shared_ptr<pg_manager> pm) {
        _pm = std::move(pm);
    }

    void send_data_statistics_request(
      std::map<std::string, observability::cluster_io> &ios);

    void load_pgs() override;

    bool is_terminate() noexcept override;

    void connect_osd(pg::osd_info_t &) override;
    void remove_osd_connect(int , utils::complete_fun&& ) override;

    void delete_pg_from_osd(const google::protobuf::Map<google::protobuf::int32, msg::PGInfos> &,
            uint64_t,
            std::unordered_map<monitor::monitor_client::pg_map::pg_id_type, std::unique_ptr<pg::pg_info_type>> &) override;

    void create_pg(monitor::monitor_client::pg_map::pool_id_type pool_id,
                  std::string& pool_name,
                  monitor::monitor_client::pg_map::version_type pool_version,
                  const msg::PGInfo &info) override;

    void remove_pg(monitor::monitor_client::pg_map::pool_id_type pool_id,
                  monitor::monitor_client::pg_map::pg_id_type pg_id,
                  monitor::monitor_client::pg_map::version_type pool_version) override;

    void change_pg_membership(const msg::PGInfo &,
                    monitor::monitor_client::pg_map::pool_id_type,
                    monitor::monitor_client::pg_map::version_type,
                    monitor::monitor_client::pg_map::pg_id_type) override;

    void check_and_active_pg(monitor::monitor_client::pg_map::pool_id_type pool_id, monitor::monitor_client::pg_map::pg_id_type pg_id,
                              monitor::monitor_client::pg_map::version_type pool_version, const msg::PGInfo &info) override;

    bool in_monitor_list(const msg::PGInfo &info) override;
private:
    std::shared_ptr<pg_manager> _pm;
};

std::shared_ptr<const pg_event_handlers> make_pg_event_handlers(std::weak_ptr<monitor::monitor_client> client);
