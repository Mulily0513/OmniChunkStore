// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "pg/events.h"
#include "runtime/config/config.h"
#include "pg/types.h"
#include "service/controlplane/monitor_client.h"
#include "pg/mutable/data_statistics.h"
#include "transport/generated/internal_osd.pb.h"

#include <boost/property_tree/ptree_fwd.hpp>
#include <set>
#include <unordered_map>

class pg_manager;

class connect_cache;

class controlplane : public std::enable_shared_from_this<controlplane> {
public:
    using endpoint = monitor::monitor_client::endpoint;
    controlplane(const std::vector<endpoint>& endpoints, size_t max_fail, bool auto_reconnect,
                 std::chrono::system_clock::duration log_period);
    static std::vector<endpoint> monitor_endpoints(const boost::property_tree::ptree&);

    void register_osd(const std::string& uuid, std::function<void(int, int)> done);
    void set_connections(std::shared_ptr<connect_cache> connections) { _connections = std::move(connections); }
    void set_pg_manager(std::shared_ptr<pg_manager> pm) { _pm = std::move(pm); }
    void load_pgs();
    void load_config(std::function<int(const msg::ConfigResponse&, std::map<std::string, std::string>&)> apply, std::function<void(int)> done);
    void report_boot(int id, const std::string& address,
                     const std::map<uint32_t, pg::core_shard_map>& ports,
                     const std::string& uuid, const std::string& transport, const std::string& host,
                     std::function<void(int)> done);
    void send_data_statistics_request(std::map<std::string, observability::cluster_io>&);
    std::shared_ptr<const pg_event_handlers> events();

    std::pair<std::string, int> get_osd_addr(int osd, uint32_t shard) const;
    void create_pg(uint64_t pool, uint64_t pg, int64_t revision, std::function<void(int)> done);
    void process(const osd::add_node_request*, osd::add_node_response*, google::protobuf::Closure*);
    void process(const osd::remove_node_request*, osd::remove_node_response*, google::protobuf::Closure*);
    void process(const osd::change_nodes_request*, osd::change_nodes_response*, google::protobuf::Closure*);

    void quiesce() { _quiescing = true; _client->cancel_retries(); }
    void stop(std::function<void()> done);

private:
    friend struct controlplane_test;
    using osd_map = std::unordered_map<int, pg::osd_info_t>;
    using callback = std::function<void(int)>;
    struct pool_state {
        int64_t applied{-1};
        int64_t observed{-1};
        size_t pending{};
        bool failed{};
        bool removed{};
        std::unordered_map<uint64_t, pg::pg_info_type> local;
    };

    int poll();
    void refresh_config(std::function<void(int)> done = {});
    void post(std::function<void()> work);
    void finish_pool(int pool, int rc);
    void process_pg_map(const msg::GetPgMapResponse&);
    bool process_osd_map(const msg::GetOsdMapResponse&);
    void reconcile_pg(int pool, const msg::PGInfo&);
    void start_pg_creation(uint64_t pool, uint64_t pg, uint32_t shard, int64_t revision,
                           std::vector<pg::osd_info_t> peers, bool immutable, callback done);
    template<class Request, class Reply>
    void dispatch_management(const Request*, Reply*, google::protobuf::Closure*);
    void remove_pg(int pool, uint64_t pg);
    std::optional<std::vector<pg::osd_info_t>> members(
      const google::protobuf::RepeatedField<int32_t>&, uint32_t shard) const;
    void notify_leader(pg_leader_elected, callback done = {});
    void notify_membership(pg_membership_changed, pg_event_handlers::acknowledge);

    std::shared_ptr<monitor::monitor_client> _client;
    std::shared_ptr<pg_manager> _pm;
    std::shared_ptr<connect_cache> _connections;
    spdk_thread* _owner{spdk_get_thread()};
    utils::simple_poller _cluster_map_poller{_owner};

    // Only the owner writes these maps. Other shards read an immutable copy of OSD endpoints.
    std::shared_ptr<const osd_map> _routing;
    int64_t _osd_version{-1};
    std::set<std::pair<int, uint32_t>> _retry_connections;
    std::unordered_map<int, pool_state> _pools;
    std::set<std::pair<uint64_t, uint64_t>> _creating;
    int _id{-1};
    size_t _pg_operations{};
    bool _map_requested{};
    bool _config_requested{};
    chunkserver::config::snapshot_state _config_state;
    void report_config(int rc);
    std::function<int(const msg::ConfigResponse&, std::map<std::string, std::string>&)> _apply_config;
    bool _booted{};
    bool _quiescing{};
    std::chrono::steady_clock::time_point _next_poll{};
    std::function<void()> _on_stop;

    // Cross-shard PG results are applied by the owner. When posting to the
    // SPDK inbox fails, this queue preserves the completion for the next poll.
    std::mutex _delivery_mutex;
    std::deque<std::function<void()>> _deliveries;
};
