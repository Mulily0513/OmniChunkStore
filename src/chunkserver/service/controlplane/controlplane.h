// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include "pg/events.h"
#include "runtime/config/config.h"
#include "runtime/observability/client_io.h"
#include "pg/types.h"
#include "transport/generated/monitor.grpc.pb.h"
#include "runtime/simple_poller.h"

#include <grpcpp/server.h>
#include <deque>
#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>

class pg_lifecycle;

class connect_cache;

class controlplane : public std::enable_shared_from_this<controlplane>,
                     public msg::OSDControlService::AsyncService {
public:
    using apply_config_callback = std::function<int(const msg::ConfigResponse&, std::map<std::string, std::string>&)>;
    void start_management(std::string address, msg::OSDInfoReply inventory,
                          std::string fence_path, apply_config_callback apply,
                          std::function<void(int)> start, std::function<void(bool)> listening);
    void stop_management();

    void set_connections(std::shared_ptr<connect_cache> connections) { _connections = std::move(connections); }
    void set_pg_lifecycle(std::shared_ptr<pg_lifecycle> pm) { _pm = std::move(pm); }
    void load_pgs();
    int publish_inventory(const std::string& address, const std::map<uint32_t, pg::core_shard_map>& ports,
                          const std::string& host);
    std::shared_ptr<const pg_event_handlers> events();

    std::pair<std::string, int> get_osd_addr(int osd, uint32_t shard) const;
    void quiesce() { _quiescing = true; }
    void stop(std::function<void()> done);

private:
    struct shard_observation {
        std::atomic<bool> outstanding{false};
        mutable std::mutex sample_mutex;
        uint64_t progress{};
        int64_t last_progress_ms{};
        observability::client_io_counters client_io;
    };
    void probe_management_shards();
    struct management_call;
    template<class Request, class Reply, auto handler> struct management_unary;
    using management_done = std::function<void(grpc::Status)>;
    grpc::Status get_management_info(const msg::OSDInfoRequest&, msg::OSDInfoReply&);
    grpc::Status get_management_status(const msg::OSDStatusRequest&, msg::OSDStatusReply&);
    void initialize_management(const msg::InitializeOSDRequest&, msg::OSDControlAck&, management_done);
    void apply_management(const msg::OSDDesiredState&, msg::OSDControlAck&, management_done);
    grpc::Status initialize_after_fence(const msg::InitializeOSDRequest&, msg::OSDControlAck&);
    grpc::Status apply_after_fence(const msg::OSDDesiredState&, msg::OSDControlAck&);
    void accept_management_fence(const msg::OSDControlFence&, int id, management_done);
    void arm_management_calls();
    int poll_management();
    void finish_management_start(bool ok);
    void shutdown_management_if_drained();
    static bool launch_management_work(std::function<void()> work);
    std::unique_ptr<grpc::Server> _management_server;
    std::unique_ptr<grpc::ServerCompletionQueue> _management_queue;
    std::function<void(bool)> _management_listening;
    bool _management_opening{};
    bool _management_stopping{};
    bool _management_closing{};
    bool _management_fence_pending{};
    msg::OSDInfoReply _inventory;
    std::string _management_fence_path;
    std::function<void(int)> _start_assigned_osd;
    int64_t _desired_revision{-1};
    int64_t _applied_desired_revision{-1};
    struct membership_observation {
        pg_membership_changed committed;
        pg_event_handlers::acknowledge acknowledge;
    };
    struct pg_observation {
        std::optional<pg::pg_info_type> local;
        std::optional<pg_leader_elected> leader;
        std::optional<membership_observation> membership;
        std::optional<uint32_t> frozen_shard;
        std::optional<immutable_target_completed> target_completion;
        uint64_t sealed_epoch{};
        uint64_t retired_epoch{};
        bool deleting{};
    };
    std::map<std::pair<uint64_t, uint64_t>, pg_observation> _observed_pgs;
    uint64_t _observation_generation{1};
    void acknowledge_membership(const msg::GetPgMapResponse&);
    void forget_observed_leader(uint64_t pool, uint64_t pg);
    uint64_t _management_leader_revision{};
    int _management_osd_id{-1};
    bool _management_fence_uncertain{};
    std::vector<std::shared_ptr<shard_observation>> _management_shards;
    std::chrono::steady_clock::time_point _next_management_probe{};
    utils::simple_poller _management_poller{spdk_get_thread()};

    friend struct controlplane_test;
    using osd_map = std::unordered_map<int, pg::osd_info_t>;
    using callback = std::function<void(int)>;
    struct pool_state {
        int64_t applied{-1};
        int64_t observed{-1};
        size_t pending{};
        bool failed{};
        bool removed{};
    };

    int poll();
    void post(std::function<void()> work);
    void deliver(std::function<void()> work);
    void finish_pool(int pool, int rc);
    void process_pg_map(const msg::GetPgMapResponse&);
    bool process_osd_map(const msg::GetOsdMapResponse&);
    void reconcile_pg(int pool, const msg::PGInfo&, pg::storage_policy);
    void select_migrated_pg(int pool, const msg::PGInfo&, pg::storage_policy, bool member);
    void seal_pg(int pool, const msg::PGInfo&, const pg::pg_info_type*);
    void start_pg_creation(uint64_t pool, uint64_t pg, uint32_t shard,
                           std::vector<pg::osd_info_t> peers, pg::storage_policy, callback done);
    void remove_pg(int pool, uint64_t pg);
    std::optional<std::vector<pg::osd_info_t>> members(
      const google::protobuf::RepeatedField<int32_t>&, uint32_t shard) const;
    void notify_leader(pg_leader_elected, callback done = {});
    void notify_membership(pg_membership_changed, pg_event_handlers::acknowledge);

    std::shared_ptr<pg_lifecycle> _pm;
    std::shared_ptr<connect_cache> _connections;
    spdk_thread* _owner{spdk_get_thread()};
    utils::simple_poller _owner_poller{_owner};

    // Only the owner writes these maps. Other shards read an immutable copy of OSD endpoints.
    std::shared_ptr<const osd_map> _routing;
    int64_t _osd_version{-1};
    std::set<std::pair<int, uint32_t>> _retry_connections;
    std::unordered_map<int, pool_state> _pools;
    std::set<std::pair<uint64_t, uint64_t>> _creating;
    int _id{-1};
    size_t _pg_operations{};
    chunkserver::config::snapshot_state _config_state;
    std::function<int(const msg::ConfigResponse&, std::map<std::string, std::string>&)> _apply_config;
    bool _booted{};
    bool _quiescing{};
    std::function<void()> _on_stop;

    // Cross-shard PG results are applied by the owner. When posting to the
    // SPDK inbox fails, this queue preserves the completion for the next poll.
    std::mutex _delivery_mutex;
    std::deque<std::function<void()>> _deliveries;
};
