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
#include "transport/generated/monitor.grpc.pb.h"
#include "transport/generated/monitor.pb.h"
#include "runtime/utils.h"
#include "runtime/simple_poller.h"
#include "runtime/time_check.h"

#include <spdk/env.h>
#include <spdk/event.h>
#include <spdk/log.h>
#include <spdk/string.h>

#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <grpcpp/create_channel.h>
#include <mutex>
#include <optional>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <variant>
#include <vector>
#include <list>

namespace monitor {

inline constexpr uint16_t default_port = 3333;


class monitor_client {

public:

    enum response_status {
        ok,
        unknown_server_status,
        server_error,
        fail,
        OSD_NOT_REGISTERED = -156,
        OSD_ID_CONFLICT = -157,
        OSD_ADDRESS_INVALID = -158,
        OSD_UPDATE_STATE_FAILED = -159,
        OSD_INVALID_CORE_COUNT            = -160,
    };

    struct pools {
        struct pool {
            int32_t pool_id;
            std::string name;
            int32_t pg_size;
            int32_t pg_count;
            std::string failure_domain;
            std::string root;
        };

        size_t num_pool{0};
        std::unique_ptr<pool[]> data{nullptr};
    };

    struct apply_id_response {
        std::string uuid;
        int32_t id{-1};
        msg::ApplyIDErrorCode errorcode{msg::ApplyIdOk};
    };

    using response_type = std::variant<
      std::monostate,
      std::unique_ptr<pools>,
      std::unique_ptr<apply_id_response>>;

    struct request_context;
    using on_response_callback_type = std::function<void(const response_status, request_context*)>;

    struct request_context {
        monitor_client* this_client{nullptr};
        std::unique_ptr<msg::Request> req{};
        response_type response_data{};
        on_response_callback_type cb{};
    };

    struct stop_context {
        monitor_client* this_client{nullptr};
        std::optional<std::function<void()>> on_stop_cb{std::nullopt};
    };

    struct endpoint {
        std::string host{};
        uint16_t port{};
    };

    enum cached_request_class {
        general = 1,
        internal,
        none
    };

    enum pg_state {
        PgCreating = 1 << 0,
        PgActive = 1 << 1,
        PgUndersize = 1 << 2,
        PgDown = 1 << 3,
        PgRemapped = 1 << 4
    };

    struct osd_map {
        using osd_id_type = int32_t;
        using version_type = int64_t;

        std::unordered_map<osd_id_type, std::unique_ptr<pg::osd_info_t>> data{};
        version_type version{-1};
    };

    struct pg_map {
        using pool_id_type = int32_t;
        using pg_id_type = int32_t;
        using version_type = int64_t;

        struct pool_update_info{
            version_type pool_version{0};
            /* key is pg_id
             * value indicates status
             *  -1  update failed
             *  0   update completed
             *  1   update in progress
             */
            std::unordered_map<pg_id_type, int> pgs{};
        };

        bool pool_is_updating(pool_id_type pool_id){
            if(pool_update.find(pool_id) == pool_update.end())
                return false;
            bool ret = false;
            int err_count = 0;

            for(auto [_, state] : pool_update[pool_id].pgs){
                if(state == 1){
                    ret = true;
                    break;
                }else if(state == -1){
                    err_count++;
                }
            }
            if(!ret){
                if(err_count == 0){
                    pool_version[pool_id] = pool_update[pool_id].pool_version;
                }
                pool_update.erase(pool_id);
            }
            return ret;
        }

        void set_pool_update(pool_id_type pool_id, pg_id_type pg_id, version_type pool_version, int state){
            if(pool_update.find(pool_id) == pool_update.end()){
                if(state == 1){
                    pool_update_info update_info;
                    update_info.pool_version = pool_version;
                    update_info.pgs[pg_id] = state;
                    pool_update[pool_id] = std::move(update_info);
                }
            }else{
                pool_update[pool_id].pgs[pg_id] = state;
            }
        }

        void delete_pool_update(pool_id_type pool_id){
            pool_update.erase(pool_id);
        }

        void delete_pool(pool_id_type pool_id){
            pool_pg_map.erase(pool_id);
            pool_version.erase(pool_id);
            pools.erase(pool_id);
        }

        void add_pools(pool_id_type pool_id, const std::string& pool_name){
            if(not pools.contains(pool_id)){
                pools[pool_id] = pool_name;
            }
        }

        // Find the corresponding pool_id by pool_name
        bool get_pool_id(std::string &pool_name, pool_id_type& pool_id){
            for(auto &[id, name] : pools){
                if(pool_name == name){
                    pool_id = id;
                    return true;
                }
            }
            return false;
        }

        bool pool_is_exist(const pool_id_type pool_id) const {
            return pools.contains(pool_id);
        }

        std::unordered_map<pool_id_type, std::unordered_map<pg_id_type, std::unique_ptr<pg::pg_info_type>>> pool_pg_map{};
        std::unordered_map<pool_id_type, version_type> pool_version{};
        std::unordered_map<pool_id_type, pool_update_info> pool_update{};
        std::unordered_map<pool_id_type, std::string> pools;
    };

    using pg_op_complete = std::function<void (void *, int)>;
    using on_new_pg_callback_type = std::function<void(const msg::PGInfo&, const pg_map::pool_id_type, const osd_map&, pg_op_complete&&, void *)>;

    using on_cluster_map_initialized_type = std::function<void()>;

    class cluster {
    private:
        struct count_endpoint {
            endpoint ep{};
            size_t fail_count{0};
            std::shared_ptr<::grpc::Channel> channel;
        };

    public:

        cluster(
          const std::vector<endpoint>& eps,
          const size_t max_fail,
          const std::chrono::system_clock::duration dur,
          const bool auto_reconnect = true)
          : _auto_reconnect{auto_reconnect}, _max_fail{max_fail}, _log_time_check{dur} {
            for (auto& ep : eps) {
                _eps.emplace_back(ep, 0);
            }
            _eps.shrink_to_fit();
            _rpc_thread = std::thread{&cluster::run_rpc_worker, this};
        }

        ~cluster() noexcept {
            stop();
        }

    public:

        using call_callback = std::function<void(int, std::shared_ptr<msg::Response>)>;

        cluster(const cluster&) = delete;
        cluster& operator=(const cluster&) = delete;

        bool is_connected() noexcept {
            std::lock_guard<std::mutex> lock{_state_mutex};
            return _is_connected;
        }

        auto connected_at() noexcept {
            std::lock_guard<std::mutex> lock{_state_mutex};
            return _connected_at;
        }

        void connect() {
            _stub.reset();
            _channel.reset();
            _current_ep = nullptr;
            {
                std::lock_guard<std::mutex> lock{_state_mutex};
                _is_connected = false;
                _connected_at = {};
            }

            if (_eps.empty()) {
                return;
            }

            for (size_t i = 0; i < _eps.size(); ++i) {
                auto& ep = _eps[(_next_ep + i) % _eps.size()];
                if (ep.ep.host.empty() || ep.ep.port == 0) {
                    ++ep.fail_count;
                    continue;
                }

                auto target = ep.ep.host + ":" + std::to_string(ep.ep.port);
                // Keep the resolver/subchannel alive across failed probes.
                // Recreating a lazy channel every 250ms can cancel DNS and
                // backoff progress forever after a network interruption.
                if (!ep.channel) {
                    ep.channel = ::grpc::CreateChannel(target, ::grpc::InsecureChannelCredentials());
                } else {
                    ::grpc::experimental::ChannelResetConnectionBackoff(ep.channel.get());
                }
                _channel = ep.channel;
                // CreateChannel is lazy and does not prove that this endpoint
                // is reachable.  Monitors that are not the elected leader do
                // not expose the service in the current deployment, so mark
                // the endpoint usable only after a short connectivity probe.
                if (!_channel->WaitForConnected(
                      std::chrono::system_clock::now() + std::chrono::milliseconds(250))) {
                    ++ep.fail_count;
                    _channel.reset();
                    continue;
                }
                _stub = msg::MonitorService::NewStub(_channel);
                ep.fail_count = 0;
                _current_ep = &ep;
                {
                    std::lock_guard<std::mutex> lock{_state_mutex};
                    _is_connected = true;
                    _connected_at = std::chrono::system_clock::now();
                }
                _next_ep = (_next_ep + i + 1) % _eps.size();
                SPDK_INFOLOG(mon, "Created gRPC channel to monitor %s\n", target.c_str());
                break;
            }

            if (not _stub) {
                if (_log_time_check.check_and_update()) {
                    SPDK_ERRLOG("ERROR: Connect to monitor cluster fail\n");
                }
                std::lock_guard<std::mutex> lock{_state_mutex};
                _is_connected = false;
            }
        }

        bool call_async(const msg::Request& request, call_callback callback) noexcept {
            try {
                {
                    std::lock_guard<std::mutex> lock{_rpc_mutex};
                    if (_stopping) {
                        return false;
                    }
                    _rpc_queue.push_back(rpc_call{request, std::move(callback)});
                }
                _rpc_cv.notify_one();
                return true;
            } catch (...) {
                return false;
            }
        }

        bool request_reconnect() noexcept {
            {
                std::lock_guard<std::mutex> lock{_rpc_mutex};
                if (_stopping) {
                    return false;
                }
                if (_reconnect_requested) {
                    return false;
                }
                _reconnect_requested = true;
            }
            _rpc_cv.notify_one();
            return true;
        }

        void stop() noexcept {
            {
                std::lock_guard<std::mutex> lock{_rpc_mutex};
                if (_stopping) {
                    return;
                }
                _stopping = true;
                _rpc_queue.clear();
            }
            _rpc_cv.notify_one();
            if (_rpc_thread.joinable()) {
                SPDK_NOTICELOG("monitor rpc worker stopping\n");
                _rpc_thread.join();
            }
            _stub.reset();
            _channel.reset();
        }

        void inc_fail() noexcept {
            if (not _current_ep) {
                if (_auto_reconnect) {
                    connect();
                }
                return;
            }
            ++_current_ep->fail_count;

            if (_current_ep->fail_count >= _max_fail) {
                if (_log_time_check.check_and_update()) {
                    SPDK_NOTICELOG(
                      "Current connection to monitor(%s:%u) has exceed max fail count(%lu)\n",
                      _current_ep->ep.host.c_str(), _current_ep->ep.port, _max_fail);
                }
                {
                    std::lock_guard<std::mutex> lock{_state_mutex};
                    _is_connected = false;
                }
                // connect() publishes its state under the same mutex. Never
                // hold it across reconnect or the RPC worker deadlocks.
                if (_auto_reconnect) {
                    connect();
                }
            }
        }

        int call(const msg::Request& request, std::shared_ptr<msg::Response>& response) noexcept {
            if (not _stub) {
                connect();
                if (not _stub) {
                    return -ENOTCONN;
                }
            }

            try {
                ::grpc::ClientContext context;
                context.set_deadline(
                  std::chrono::system_clock::now() + std::chrono::seconds(2));
                auto response_value = std::make_shared<msg::Response>();
                auto status = _stub->Handle(&context, request, response_value.get());
                if (!status.ok()) {
                    inc_fail();
                    return -EIO;
                }
                response = std::move(response_value);
                return 0;
            } catch (...) {
                inc_fail();
                return -EIO;
            }
        }

    private:

        struct rpc_call {
            msg::Request request;
            call_callback callback;
        };

        void run_rpc_worker() noexcept {
            SPDK_NOTICELOG("monitor rpc worker started\n");
            while (true) {
                std::optional<rpc_call> call_request;
                bool reconnect = false;
                {
                    std::unique_lock<std::mutex> lock{_rpc_mutex};
                    _rpc_cv.wait(lock, [this] {
                        return _stopping || _reconnect_requested || not _rpc_queue.empty();
                    });
                    if (_stopping) {
                        SPDK_NOTICELOG("monitor rpc worker stopped\n");
                        return;
                    }
                    reconnect = _reconnect_requested;
                    _reconnect_requested = false;
                    if (not reconnect && not _rpc_queue.empty()) {
                        call_request = std::move(_rpc_queue.front());
                        _rpc_queue.pop_front();
                    }
                }

                if (reconnect) {
                    connect();
                    continue;
                }
                if (not call_request) {
                    continue;
                }

                std::shared_ptr<msg::Response> response;
                const auto started_at = std::chrono::steady_clock::now();
                const auto result = call(call_request->request, response);
                const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - started_at).count();
                if (elapsed_us >= 100'000) {
                    SPDK_WARNLOG(
                      "slow monitor rpc case %d result %d elapsed_us %ld\n",
                      static_cast<int>(call_request->request.union_case()),
                      result,
                      elapsed_us);
                }
                try {
                    call_request->callback(result, std::move(response));
                } catch (...) {
                    // A completion callback must not terminate the RPC worker.
                }
            }
        }

        bool _auto_reconnect{true};
        bool _is_connected{false};
        std::vector<count_endpoint> _eps{};
        const size_t _max_fail{};
        count_endpoint* _current_ep{nullptr};
        size_t _next_ep{0};
        std::shared_ptr<::grpc::Channel> _channel{};
        std::unique_ptr<msg::MonitorService::Stub> _stub{};
        std::chrono::system_clock::time_point _connected_at{};
        utils::time_check _log_time_check;
        std::mutex _state_mutex;
        std::mutex _rpc_mutex;
        std::condition_variable _rpc_cv;
        std::deque<rpc_call> _rpc_queue;
        std::thread _rpc_thread;
        bool _reconnect_requested{false};
        bool _stopping{false};
    };

public:

    monitor_client() = delete;

    monitor_client(
      const std::vector<endpoint>& endpoints,
      std::optional<on_cluster_map_initialized_type>&& cluster_map_init_cb = std::nullopt,
      int osd_id = -1,
      const size_t max_fail = 5,
      const bool auto_reconnect = true,
      const std::chrono::system_clock::duration dur = std::chrono::seconds{10})
      : _cluster{std::make_unique<cluster>(endpoints, max_fail, dur, auto_reconnect)}
      , _self_osd_id{osd_id}
      , _current_thread{::spdk_get_thread()}
      , _current_core{::spdk_env_get_current_core()}
      , _log_time_check{dur}
      , _cluster_map_init_cb{std::move(cluster_map_init_cb)} {}

    monitor_client(const monitor_client&) = delete;

    monitor_client(monitor_client&&) = default;

    monitor_client& operator=(const monitor_client&) = delete;

    monitor_client& operator=(monitor_client&&) = delete;

    ~monitor_client() noexcept {
        if (_cluster) {
            _cluster->stop();
        }
    }

public:

    bool is_running() noexcept { return _is_running; }

    auto is_pg_map_empty() noexcept { return _pg_map.pool_pg_map.empty(); }

    std::pair<std::string, int> get_osd_addr(int osd_id, uint32_t shard_id) {
        auto it = _osd_map.data.find(osd_id);
        if (it == _osd_map.data.end()) {
            return std::make_pair<std::string, int>("", 0);
        }

        return std::pair<std::string, int>{it->second->address, it->second->sharded_ports.at(shard_id).port};
    }

    auto last_cluster_map_at() noexcept {
        return _last_cluster_map_at;
    }

    virtual bool is_terminate() noexcept {
        return _is_terminate;
    }

public:

    void start();
    void handle_start();

    void stop(std::optional<std::function<void()>>&& cb = std::nullopt);
    void handle_stop(std::unique_ptr<stop_context>);

    virtual void load_pgs() {};

    void start_cluster_map_poller();
    void handle_start_cluster_map_poller();

    void emplace_list_pool_request(on_response_callback_type&& cb);
    void emplace_apply_id_request(const std::string& uuid, on_response_callback_type&& cb);

    // The OSD gets its logical ID after it registers its durable UUID.
    void set_osd_id(int osd_id) noexcept { _self_osd_id = osd_id; }

    void handle_emplace_request(request_context*);
    void send_cluster_map_request();
    bool core_poller_handler();
    pg::osd_info_t* get_pg_first_available_osd_info(int32_t pool_id, int32_t pg_id);
    pg::osd_info_t* get_pg_available_osd_info(
      int32_t pool_id,
      int32_t pg_id,
      int32_t excluded_osd_id);
    int get_pg_num(int32_t pool_id);
    pg::osd_info_t* get_osd_info(const int32_t node_id);
    pg_map& get_pg_map(){
        return _pg_map;
    }

    void enqueue_request(request_context*);
    // Peer connections are data-plane state.  They are established and
    // retried independently of the control-plane map.  A failed connection
    // must not prevent the current PG map from being applied.
    virtual void connect_osd(pg::osd_info_t &);
    virtual void remove_osd_connect(int , utils::complete_fun&& conn_cb) {
        conn_cb(nullptr, 0);
    };

    virtual void delete_pg_from_osd(const google::protobuf::Map<google::protobuf::int32, msg::PGInfos> &, uint64_t,
                std::unordered_map<monitor::monitor_client::pg_map::pg_id_type, std::unique_ptr<pg::pg_info_type>> &) {};

    virtual void change_pg_membership(const msg::PGInfo &,
                        pg_map::pool_id_type,
                        pg_map::version_type,
                        pg_map::pg_id_type) {};
private:
    [[gnu::always_inline]] bool valid_osd_address(const std::string& host, const int port) {
        return not (host.empty() and port == 0);
    }

private:

    void process_pg_map(const msg::GetPgMapResponse& pg_map_response);
    void process_osd_map(std::shared_ptr<msg::Response> response);
    void process_clustermap_response(std::shared_ptr<msg::Response> response);
    void process_response(std::shared_ptr<msg::Response> response);
    bool handle_response();
    void consume_general_request();
    void consume_internal_request();
    bool consume_request();

    struct rpc_completion {
        monitor_client* owner{nullptr};
        cached_request_class request_class{cached_request_class::none};
        request_context* request_ctx{nullptr};
        std::shared_ptr<msg::Request> retry_request{nullptr};
        int result{0};
        std::shared_ptr<msg::Response> response{nullptr};
    };

    bool submit_request(
      const msg::Request&,
      cached_request_class,
      request_context* = nullptr,
      std::shared_ptr<msg::Request> = nullptr);
    static void do_rpc_completion(void*);
    void handle_rpc_completion(std::unique_ptr<rpc_completion>);

public:
    virtual void create_pg(pg_map::pool_id_type pool_id, std::string& pool_name, pg_map::version_type pool_version, const msg::PGInfo &info);
    virtual void remove_pg(pg_map::pool_id_type pool_id, pg_map::pg_id_type pg_id, pg_map::version_type pool_version);
    virtual void check_and_active_pg(pg_map::pool_id_type pool_id, pg_map::pg_id_type pg_id,
                               pg_map::version_type pool_version, const msg::PGInfo &info) {};
    void send_leader_be_elected_notify_request(
                               int32_t leader_id,
                               uint64_t pool_id,
                               uint64_t pg_id,
                               std::vector<int32_t> osd_list,
                               std::vector<int32_t> new_osd_list);

    void send_pg_member_change_finished_notify(
                               int result,
                               uint64_t pool_id,
                               uint64_t pg_id,
                               std::vector<int32_t> osd_list,
                               on_response_callback_type&& cb = {});

    virtual bool in_monitor_list(const msg::PGInfo &) {
        return true;
    }

    bool get_pool_id(std::string &pool_name, pg_map::pool_id_type& pool_id) {
        return _pg_map.get_pool_id(pool_name, pool_id);
    }

    bool pool_is_exist(const pg_map::pool_id_type pool_id) const {
        return _pg_map.pool_is_exist(pool_id);
    }
protected:
    pg_map _pg_map{};
    osd_map _osd_map{};
    bool _is_terminate{false};
     
private:
    std::unique_ptr<cluster> _cluster{nullptr};

    int _self_osd_id{-1};

    bool _is_running{false};

    utils::simple_poller _get_cluster_map_poller{};
    utils::simple_poller _core_poller{};
    ::spdk_thread* _current_thread{nullptr};
    uint32_t _current_core{0};

    cached_request_class _cached{cached_request_class::none};
    std::list<std::unique_ptr<request_context>> _requests{};
    std::list<std::unique_ptr<request_context>> _on_flight_requests{};
    std::list<std::unique_ptr<msg::Request>> _internal_requests{};
    std::deque<std::shared_ptr<msg::Response>> _response_queue{};

    size_t _request_counter{0};

    utils::time_check _log_time_check;

    std::chrono::system_clock::time_point _last_cluster_map_at{};
    std::chrono::system_clock::time_point _last_reconnect_requested_at{};
    // The SPDK poller runs continuously. Keep reconnect diagnostics bounded
    // when a Monitor RPC is stuck, otherwise the warning itself can dominate
    // the OSD log and consume a noticeable amount of CPU.
    utils::time_check _cluster_map_log_time_check{std::chrono::seconds{10}};
    std::optional<on_cluster_map_initialized_type> _cluster_map_init_cb{std::nullopt};

private:

    static constexpr uint64_t _poll_period_us{3000000};
};

struct delete_pg_context {
    monitor_client *cli;
    monitor_client::pg_map::pool_id_type pool_id;
    monitor_client::pg_map::pg_id_type pg_id;
    monitor_client::pg_map::version_type pool_version;
};

void delete_pg_done(void *arg, int perrono);

}
