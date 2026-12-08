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
#include "osd.h"

#include "config/config.h"
#include "localstore/device_config.h"
#include "localstore/storage_manager.h"
#include "observability/data_statistics.h"
#include "observability/logging_config.h"
#include "observability/metrics.h"
#include "observability/tracing.h"
#include "pg/blob_recovery.h"
#include "pg/manager.h"
#include "runtime/core_sharded.h"
#include "runtime/get_core.h"
#include "runtime/memory/buffer_pool.h"
#include "service/controlplane/controlplane.h"
#include "service/dataplane/dataplane.h"
#include "transport/rpc/connect_cache.h"
#include "transport/rpc/server.h"

#include <spdk/event.h>
#include <spdk/log.h>
#include <spdk/uuid.h>
#include <sys/socket.h>

#include <array>
#include <cstdio>
#include <iostream>
#include <unistd.h>

namespace {
class osd_app {
public:
    int run(int argc, char** argv, int ready_fd);
    ~osd_app();
    void request_stop();

private:
    enum class stop_step { listeners, statistics, monitor, pg, connections, storage, done };

    bool configure(spdk_app_opts&);
    void start();
    void storage_ready(int rc);
    void start_pg(int id);
    void recover_pg(int rc);
    void start_services();
    void report_boot();
    void stop_next(int rc = 0);
    void resume_stop(int rc);
    void fail(const char* operation, int rc);
    void remove_bdev_config() const;
    void on_shards(std::function<void(uint32_t, std::function<void(int)>)> work,
                   std::function<void(int)> done);

    chunkserver::config::startup_config _config;
    localstore::device_config _device;
    pg_manager::timing _timing;
    std::string _bdev_config;
    std::string _bdev_name;
    std::string _uuid;
    int _id{-1};
    int _exit_code{};
    int _ready_fd{-1};
    int _device_lock{-1};
    bool _runtime_started{};
    bool _startup_io{};
    bool _shutdown_started{};
    bool _shutdown_requested{};
    bool _storage_entered{};
    stop_step _stop_step{stop_step::listeners};

    pg_recovery _recovered;
    std::vector<controlplane::endpoint> _monitors;
    std::shared_ptr<connect_cache> _connections;
    std::shared_ptr<controlplane> _monitor;
    std::shared_ptr<pg_manager> _pg;
    std::unique_ptr<google::protobuf::Service> _replication;
    std::unique_ptr<dataplane> _service;
    msg::rpc_server _listeners;
    std::shared_ptr<observability::Metrics> _metrics;
    std::vector<spdk_poller*> _samplers;
};

// SPDK's shutdown callback does not carry an argument.
osd_app* active_app{};

struct pg_start_completion : utils::context {
    explicit pg_start_completion(std::function<void(int)> done) : done(std::move(done)) {}
    void finish(int rc) override { done(rc); }
    std::function<void(int)> done;
};

bool osd_app::configure(spdk_app_opts& opts) {
    if (!_config.configure(opts)) return false;
    std::string error;
    if (!chunkserver::log::configure(_config.settings, opts, error)) {
        std::cerr << "Invalid ChunkServer logging configuration: " << error << '\n';
        return false;
    }
    if (!_config.lock()) {
        std::cerr << "Cannot lock OSD state directory " << _config.directory << '\n';
        return false;
    }
    if (!_listeners.configure(_config.settings)) return false;
    _monitors = controlplane::monitor_endpoints(_config.settings);
    if (_monitors.empty()) {
        std::cerr << "No monitor cluster is specified\n";
        return false;
    }
    _timing = pg_manager::read_timing(_config.settings);
    if (!_device.load(_config.settings, _config.directory, _config.legacy_id,
                      _config.mkfs, _config.force)) return false;

    const auto identity = localstore::device_identity(_device.backend, _device.address);
    if (!identity || (_device_lock = localstore::lock_device(*identity)) < 0) {
        std::cerr << "Cannot lock OSD device " << _device.address << '\n';
        return false;
    }
    if (_config.mkfs) {
        spdk_uuid uuid{};
        if (_config.uuid) {
            if (spdk_uuid_parse(&uuid, _config.uuid) != 0) {
                std::cerr << "Invalid --uuid\n";
                return false;
            }
            _uuid = _config.uuid;
        } else {
            spdk_uuid_generate(&uuid);
            char value[SPDK_UUID_STRING_LEN]{};
            if (spdk_uuid_fmt_lower(value, sizeof(value), &uuid) != 0) return false;
            _uuid = value;
        }
    } else if (!_device.load_layout(_config.cores)) {
        std::cerr << "Cannot read shard layout from " << _device.path << '\n';
        return false;
    }

    _bdev_name = _device.bdev_name();
    _bdev_config = "/var/tmp/osd_bdev_" + std::to_string(getpid()) + ".json";
    if (!_device.write_spdk_config(_bdev_config)) {
        std::cerr << "Cannot write SPDK configuration " << _bdev_config << '\n';
        return false;
    }
    opts.json_config_file = _bdev_config.c_str();
    return true;
}

void osd_app::remove_bdev_config() const {
    if (!_bdev_config.empty()) std::remove(_bdev_config.c_str());
}

osd_app::~osd_app() {
    if (_device_lock >= 0) ::close(_device_lock);
    _config.unlock();
    // A launcher observing EOF can roll back peers as soon as our state is clean.
    if (_ready_fd >= 0) ::close(_ready_fd);
}

int osd_app::run(int argc, char** argv, int ready_fd) {
    _ready_fd = ready_fd;
    spdk_app_opts opts{};
    spdk_app_opts_init(&opts, sizeof(opts));
    opts.name = "block";
    opts.iova_mode = "va";
    opts.num_entries = 0;
    opts.print_level = SPDK_LOG_DEBUG;
    opts.shutdown_cb = [] { active_app->request_stop(); };
    const auto parse_rc = _config.parse(argc, argv, opts);
    if (parse_rc != SPDK_APP_PARSE_ARGS_SUCCESS) return parse_rc;

    try {
        if (!configure(opts)) {
            remove_bdev_config();
            utils::unclaim_cores();
            return -EINVAL;
        }
    } catch (const std::exception& error) {
        std::cerr << "Invalid OSD startup configuration: " << error.what() << '\n';
        remove_bdev_config();
        utils::unclaim_cores();
        return -EINVAL;
    }

    active_app = this;
    const auto rc = spdk_app_start(&opts, [](void* arg) { static_cast<osd_app*>(arg)->start(); }, this);
    active_app = nullptr;
    remove_bdev_config();
    spdk_app_fini();
    buffer_pool_fini();
    utils::unclaim_cores();
    return rc;
}

void osd_app::start() {
    remove_bdev_config();
    core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(), "osd");
    _runtime_started = true;
    if (_shutdown_requested) return request_stop();
    if (!buffer_pool_init()) {
        fail("initialize DMA buffers", -ENOMEM);
        return;
    }

    _startup_io = _storage_entered = true;
    auto done = [this](void*, int rc) { storage_ready(rc); };
    if (_config.mkfs) {
        storage_init(_bdev_name, _uuid, _config.force, std::move(done), nullptr);
    } else {
        storage_load(_bdev_name, std::move(done), nullptr, &_uuid,
                     _recovered.scan_handlers(core_sharded::get_core_sharded().count()));
    }
}

void osd_app::storage_ready(int rc) {
    _startup_io = false;
    if (rc != 0) return fail("open LocalStore", rc);
    if (_config.mkfs) {
        if (!_device.save_layout() ||
            !chunkserver::config::write_state(_config.directory + "/core_size",
                                             std::to_string(_config.cores))) {
            return fail("save LocalStore shard layout", -EIO);
        }
        SPDK_NOTICELOG("mkfs done\n");
        return request_stop();
    }
    if (_shutdown_requested) return request_stop();

    _connections = std::make_shared<connect_cache>(core_sharded::get_core_sharded(), _config.settings);
    _monitor = std::make_shared<controlplane>(_monitors, 5, true, std::chrono::seconds{10});
    _monitor->set_connections(_connections);
    _monitor->register_osd(_uuid, [this](int error, int id) {
        if (_shutdown_requested) return;
        if (error != 0) return fail("register OSD UUID", error);
        start_pg(id);
    });
}

void osd_app::start_pg(int id) {
    _id = id;
    _startup_io = true;
    _pg = std::make_shared<pg_manager>(id, _connections, _timing.heartbeat, _timing.lease, _timing.election);
    _monitor->set_pg_manager(_pg);
    _pg->start(new pg_start_completion([this](int rc) { recover_pg(rc); }), _monitor->events());
}

void osd_app::recover_pg(int rc) {
    if (rc || _shutdown_requested) {
        _startup_io = false;
        if (rc) return fail("start PG Manager", rc);
        return request_stop();
    }
    _pg->recover(_recovered, [this](void*, int result) {
        _startup_io = false;
        if (result) return fail("recover PGs", result);
        if (_shutdown_requested) return request_stop();
        _monitor->load_pgs();
        start_services();
    });
}

void osd_app::on_shards(std::function<void(uint32_t, std::function<void(int)>)> work,
                        std::function<void(int)> done) {
    auto& runtime = core_sharded::get_core_sharded();
    const auto count = runtime.count();
    if (!count) {
        done(0);
        return;
    }
    auto* origin = new utils::switch_core_context{
        [done = std::move(done)](void*, int rc) { done(rc); }, nullptr, spdk_get_thread(), 0};
    auto* barrier = new utils::multi_complete(count, count, utils::switch_core_func, origin);
    for (uint32_t shard = 0; shard < count; ++shard) {
        auto rc = runtime.invoke_on(shard, [work, shard, barrier] {
            work(shard, [barrier](int rc) { barrier->complete(rc); });
        });
        if (rc) barrier->complete(rc);
    }
}

void osd_app::start_services() {
    g_data_statistics = std::make_shared<data_statistics>();
    observability::tracing::initialize();
    _metrics = observability::Metrics::start(_config.settings, _bdev_name.c_str());
    if (_ready_fd >= 0 && !_metrics && _config.settings.get<uint16_t>("metrics_port", 0) != 0) {
        return fail("start required Metrics listener", -EADDRINUSE);
    }

    _replication = _pg->make_replication_service();
    const auto count = core_sharded::get_core_sharded().count();
    _listeners.resize(count);
    _service = std::make_unique<dataplane>(_pg.get(), _monitor, _listeners);
    _samplers.resize(count);
    _startup_io = true;
    on_shards([this](uint32_t shard, auto done) {
        std::array<google::protobuf::Service*, 3> services{
            _replication.get(), static_cast<osd::rpc_service_osd*>(_service.get()),
            static_cast<osd::internal_rpc_service_osd*>(_service.get())};
        if (_metrics) _samplers[shard] = observability::start_spdk_sampler(shard == 0);
        try {
            _listeners.start_shard(shard, _config.directory, _config.settings, services);
        } catch (const std::exception& error) {
            SPDK_ERRLOG("Cannot start RPC on shard %u: %s\n", shard, error.what());
            done(-EIO);
            return;
        }
        done(0);
    }, [this](int rc) {
        _startup_io = false;
        if (rc) return fail("start RPC listeners", rc);
        if (_shutdown_requested) return request_stop();
        report_boot();
    });
}

void osd_app::report_boot() {
    const auto& cores = core_sharded::get_shard_cores();
    std::map<uint32_t, pg::core_shard_map> ports;
    for (uint32_t shard = 0; shard < _listeners.count(); ++shard) {
        ports.emplace(shard, pg::core_shard_map{_listeners.port(shard), cores[shard], shard});
    }
    _monitor->report_boot(_id, _listeners.address(), ports, _uuid,
      _listeners.describe(_config.settings), _config.settings.get<std::string>("osd_host", ""),
      [this](int rc) {
        if (_shutdown_requested) return;
        if (rc) return fail("report OSD boot", rc);
        g_data_statistics->set_reporter([this](auto& stats) {
            _monitor->send_data_statistics_request(stats);
        });
        if (_ready_fd >= 0) {
            const char ready = 'R';
            const auto result = ::send(_ready_fd, &ready, sizeof(ready), MSG_NOSIGNAL);
            ::close(std::exchange(_ready_fd, -1));
            if (result != sizeof(ready)) fail("report launcher readiness", -EIO);
        }
    });
}

void osd_app::fail(const char* operation, int rc) {
    SPDK_ERRLOG("OSD failed to %s: %d\n", operation, rc);
    if (!_exit_code) _exit_code = rc;
    request_stop();
}

void osd_app::request_stop() {
    _shutdown_requested = true;
    if (!_runtime_started || _startup_io || _shutdown_started) return;
    _shutdown_started = true;
    stop_next();
}

void osd_app::resume_stop(int rc) {
    auto* origin = new utils::switch_core_context{
        [this](void*, int result) { stop_next(result); }, nullptr,
        spdk_thread_get_app_thread(), 0};
    utils::switch_core_func(origin, rc);
}

void osd_app::stop_next(int rc) {
    if (rc && !_exit_code) _exit_code = rc;
    switch (_stop_step) {
    case stop_step::listeners:
        if (_monitor) _monitor->quiesce();
        _stop_step = stop_step::statistics;
        if (_listeners.count()) {
            return on_shards([this](uint32_t shard, auto done) {
                observability::stop_spdk_sampler(_samplers[shard]);
                _listeners.stop_shard(shard, [done = std::move(done)] { done(0); });
            }, [this](int result) { stop_next(result); });
        }
        [[fallthrough]];
    case stop_step::statistics:
        _stop_step = stop_step::monitor;
        _listeners.stop_write_rings();
        if (g_data_statistics) return g_data_statistics->stop([this] { stop_next(); });
        [[fallthrough]];
    case stop_step::monitor:
        _stop_step = stop_step::pg;
        if (_monitor) return _monitor->stop([this] { stop_next(); });
        [[fallthrough]];
    case stop_step::pg:
        _stop_step = stop_step::connections;
        if (_pg) return _pg->stop([this](void*, int result) { resume_stop(result); }, nullptr);
        [[fallthrough]];
    case stop_step::connections:
        _stop_step = stop_step::storage;
        if (_connections) return _connections->stop([this] { resume_stop(0); });
        [[fallthrough]];
    case stop_step::storage:
        _stop_step = stop_step::done;
        if (_metrics) _metrics->stop();
        observability::tracing::shutdown();
        _metrics.reset();
        g_data_statistics.reset();
        if (_storage_entered) {
            return storage_fini([this](void*, int result) { stop_next(result); }, nullptr);
        }
        [[fallthrough]];
    case stop_step::done:
        core_sharded::get_core_sharded().stop();
        spdk_app_stop(_exit_code);
    }
}
} // namespace

int run_osd(int argc, char* argv[], int ready_fd) {
    return osd_app{}.run(argc, argv, ready_fd);
}
