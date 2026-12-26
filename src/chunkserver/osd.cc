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

#include "runtime/config/config.h"
#include "localstore/device_config.h"
#include "localstore/objectstore/object_store.h"
#include "localstore/storage_manager.h"
#include "runtime/observability/logging_config.h"
#include "runtime/observability/io_metrics.h"
#include "runtime/observability/runtime_metrics.h"
#include "runtime/observability/prometheus_exporter.h"
#include "localstore/core/bdev_metrics.h"
#include "transport/transport_metrics.h"
#include "pg/mutable/raftgroup/raft_metrics.h"
#include "pg/mutable/pg_metrics.h"
#include "runtime/observability/tracing.h"
#include "pg/blob_recovery.h"
#include "service/controlplane/pg_lifecycle.h"
#include "runtime/core_sharded.h"
#include "runtime/get_core.h"
#include "runtime/memory/buffer_pool.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "service/controlplane/controlplane.h"
#include "service/dataplane/dataplane.h"
#include "transport/rpc/connect_cache.h"
#include "transport/rpc/server.h"
#include "transport/rdma/memory_pool.h"

#include <spdk/event.h>
#include <spdk/bdev.h>
#include <spdk/env.h>
#include <spdk/log.h>
#include <spdk/uuid.h>
#include <cerrno>
#include <sys/socket.h>

#include <array>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <filesystem>
#include <fcntl.h>
#include <sys/sysinfo.h>
#include <spdk/thread.h>
#include <unistd.h>

namespace {
using chunkserver::config::load_json;
using chunkserver::config::read_state;

struct startup_config {
    const char* json_file{};
    const char* uuid{};
    bool mkfs{};
    bool force{};
    int legacy_id{-1};
    int cores{2};
    boost::property_tree::ptree settings;
    std::string directory;
    std::string reactor_mask;
    std::string rpc_socket;

    int parse(int argc, char** argv, spdk_app_opts& opts);
    bool configure(spdk_app_opts& opts);
    bool lock();
    void unlock() noexcept;
    ~startup_config();

private:
    int pid_fd{-1};
};

startup_config* parsing{};
option startup_options[] = {
    {"conf", required_argument, nullptr, 'C'},
    {"mkfs", no_argument, nullptr, 'f'},
    {"force", no_argument, nullptr, 'F'},
    {"id", required_argument, nullptr, 'I'},
    {"uuid", required_argument, nullptr, 'U'},
    {"core-num", required_argument, nullptr, 'S'},
    {"numa-node", required_argument, nullptr, 'N'},
    {}
};

void usage() {
    std::puts(
      "ChunkServer options:\n"
      " -C, --conf <path>     JSON configuration\n"
      " -f, --mkfs            initialize the OSD device\n"
      " -F, --force           allow reformatting\n"
      " -I, --id <id>         legacy local OSD identifier\n"
      " -U, --uuid <uuid>     optional UUID for mkfs\n"
      " -S, --core-num <num>  number of data cores for mkfs\n"
      " -N, --numa-node <id>  NUMA node");
}

int parse_option(int key, char* value) {
    switch (key) {
    case 'C': parsing->json_file = value; break;
    case 'f': parsing->mkfs = true; break;
    case 'F': parsing->force = true; break;
    case 'I': parsing->legacy_id = std::atoi(value); break;
    case 'U': parsing->uuid = value; break;
    case 'S': parsing->cores = std::atoi(value); break;
    case 'N': utils::g_numa_node = std::atoi(value); break;
    default: return -EINVAL;
    }
    return 0;
}

int startup_config::parse(int argc, char** argv, spdk_app_opts& opts) {
    parsing = this;
    const auto rc = spdk_app_parse_args(argc, argv, &opts, "C:I:U:fFS:N:",
                                        startup_options, parse_option, usage);
    parsing = nullptr;
    return rc;
}

bool startup_config::configure(spdk_app_opts& opts) {
    if (mkfs && (cores <= 0 || cores > std::min(get_nprocs(), utils::MAX_CPU_CORES))) {
        std::cerr << "invalid --core-num " << cores << '\n';
        return false;
    }
    if (utils::g_numa_node >= 0 && utils::g_numa_node > utils::get_numa_node()) {
        std::cerr << "invalid --numa-node " << utils::g_numa_node << '\n';
        return false;
    }

    std::string error;
    if (!json_file || !load_json(json_file, settings, error)) {
        std::cerr << "Cannot load ChunkServer configuration: "
                  << (json_file ? error : "--conf is required") << '\n';
        return false;
    }
    const auto base = settings.get<std::string>("osd_data_dir", "/var/lib/omnistore");
    directory = settings.get<std::string>("osd_local_dir",
      base + (legacy_id >= 0 ? "/osd-" + std::to_string(legacy_id) : "/osd"));
    std::error_code ec;
    std::filesystem::create_directories(directory, ec);
    if (ec) {
        std::cerr << "Cannot create " << directory << ": " << ec.message() << '\n';
        return false;
    }

    opts.no_huge = settings.get("osd_no_huge", opts.no_huge);
    opts.mem_size = settings.get("osd_mem_size_mb", opts.no_huge ? 1024 : opts.mem_size);
    constexpr auto small_key = "osd_iobuf_small_pool_count";
    constexpr auto large_key = "osd_iobuf_large_pool_count";
    if (opts.no_huge || settings.count(small_key) || settings.count(large_key)) {
        spdk_iobuf_opts iobuf{};
        spdk_iobuf_get_opts(&iobuf, sizeof(iobuf));
        iobuf.opts_size = sizeof(iobuf);
        iobuf.small_pool_count = settings.get<uint64_t>(small_key, opts.no_huge ? 2048 : iobuf.small_pool_count);
        iobuf.large_pool_count = settings.get<uint64_t>(large_key, opts.no_huge ? 256 : iobuf.large_pool_count);
        if (spdk_iobuf_set_opts(&iobuf) != 0) return false;
    }

    const auto core_path = directory + "/core_size";
    if (!mkfs) {
        const auto saved = read_state(core_path);
        if (!saved) {
            std::cerr << "Cannot read " << core_path << '\n';
            return false;
        }
        cores = std::stoi(*saved);
    }
    const auto mask = utils::get_core_mask(cores);
    if (!mask) return false;
    reactor_mask = *mask;
    rpc_socket = directory + "/osd.sock";
    opts.reactor_mask = reactor_mask.c_str();
    opts.rpc_addr = rpc_socket.c_str();
    return true;
}

bool startup_config::lock() {
    const auto path = directory + "/osd.pid";
    const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0666);
    if (fd < 0) return false;
    struct flock lock{};
    lock.l_type = F_WRLCK;
    lock.l_whence = SEEK_SET;
    if (::fcntl(fd, F_SETLK, &lock) < 0) {
        ::close(fd);
        return false;
    }
    pid_fd = fd;
    const auto pid = std::to_string(::getpid());
    return ::ftruncate(fd, 0) == 0 &&
           ::write(fd, pid.data(), pid.size()) == static_cast<ssize_t>(pid.size());
}

void startup_config::unlock() noexcept {
    if (pid_fd < 0) return;
    ::unlink((directory + "/osd.pid").c_str());
    ::close(std::exchange(pid_fd, -1));
}

startup_config::~startup_config() { unlock(); }

class osd_app {
public:
    int run(int argc, char** argv, int ready_fd);
    ~osd_app();
    void request_stop();

private:
    enum class stop_step { drain, connections, storage, done };

    bool configure(spdk_app_opts&);
    void start();
    int init_payload_pools();
    void storage_ready(int rc);
    int apply_cluster_config(const msg::ConfigResponse&, std::map<std::string, std::string>&);
    void start_assigned_osd(int id);
    void start_pg(int id);
    void recover_pg(int rc);
    void start_services();
    void publish_inventory();
    void stop_next(int rc = 0);
    void resume_stop(int rc);
    void fail(const char* operation, int rc);
    void remove_bdev_config() const;
    void on_shards(std::function<void(uint32_t, std::function<void(int)>)> work,
                   std::function<void(int)> done);

    startup_config _config;
    localstore::device_config _device;
    pg_lifecycle::timing _timing;
    uint32_t _repair_interval_ms{pg::default_repair_interval_ms};
    std::string _bdev_config;
    std::string _bdev_name;
    std::string _uuid;
    int _exit_code{};
    int _ready_fd{-1};
    int _device_lock{-1};
    bool _runtime_started{};
    bool _startup_io{};
    bool _shutdown_started{};
    bool _shutdown_requested{};
    bool _storage_entered{};
    stop_step _stop_step{stop_step::drain};

    pg_recovery _recovered;
    std::shared_ptr<connect_cache> _connections;
    std::shared_ptr<controlplane> _monitor;
    std::shared_ptr<pg_lifecycle> _pg;
    std::vector<std::shared_ptr<runtime::memory::dma_buffer_pool>> _payload_pools;
    std::vector<std::unique_ptr<dataplane>> _services;
    msg::rpc_server _listeners;
    struct metrics_components {
        explicit metrics_components(const std::string& address, const char* bdev)
          : exporter(address)
          , raft(exporter.registry())
          , transport(exporter.registry())
          , device(exporter.registry())
          , execution(exporter.registry())
          , io(exporter.registry()) {
            device.set_name(bdev);
            observability::start_pg_request_metrics(exporter.registry());
            try {
                exporter.start();
            } catch (...) {
                observability::stop_pg_request_metrics();
                throw;
            }
            observability::set_raft_metrics(&raft);
            observability::set_transport_metrics(&transport);
            observability::set_io_metrics(&io);
        }

        ~metrics_components() {
            observability::stop_pg_request_metrics();
            observability::set_io_metrics(nullptr);
            observability::set_transport_metrics(nullptr);
            observability::set_raft_metrics(nullptr);
        }

        runtime::prometheus_exporter exporter;
        observability::raft_metrics raft;
        observability::transport_metrics transport;
        observability::bdev_metrics device;
        observability::runtime_metrics execution;
        observability::io_metrics io;
    };

    std::unique_ptr<metrics_components> _metrics;
    std::vector<spdk_poller*> _spdk_metrics_pollers;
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
    if (!_config.mkfs && _config.settings.get<std::string>("osd_management_address", "").empty()) {
        std::cerr << "osd_management_address is required for Monitor-managed OSDs\n";
        return false;
    }
    _timing = pg_lifecycle::read_timing(_config.settings);
    _repair_interval_ms = pg_lifecycle::read_repair_interval_ms(_config.settings);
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
    for (const auto& pool : _payload_pools) pool->close();
    const auto registered_payload_regions = msg::rdma::shared_payload_mr_count.load(std::memory_order_acquire);
    if (registered_payload_regions != 0) {
        SPDK_ERRLOG("Cannot finalize SPDK: %zu shared DMA registrations are still active\n",
                    registered_payload_regions);
        std::_Exit(EXIT_FAILURE);
    }
    for (const auto& pool : _payload_pools) {
        if (pool.use_count() != 1 || !pool->drained()) {
            SPDK_ERRLOG("Cannot finalize SPDK: DMA pool shard %u still has %ld owners and %zu/%zu blocks in use\n",
                        pool->owner_shard(), pool.use_count(), pool->stats().blocks_in_use, pool->block_count());
            std::_Exit(EXIT_FAILURE);
        }
    }
    _payload_pools.clear();
    if (!buffer_pool_fini()) {
        SPDK_ERRLOG("Cannot finalize SPDK: record buffer leases are still active\n");
        std::_Exit(EXIT_FAILURE);
    }
    spdk_app_fini();
    utils::unclaim_cores();
    return _exit_code ? _exit_code : rc;
}


int osd_app::init_payload_pools() {
    constexpr size_t block_size = 4_MB + 4_KB;
    constexpr size_t minimum_pool_mb = 5;
    constexpr size_t maximum_pool_mb = 512;
    const auto& cores = core_sharded::get_shard_cores();
    if (cores.empty()) return -EINVAL;

    size_t budget_mb{};
    try {
        budget_mb = _config.settings.get<size_t>("dma_payload_pool_mb", 128);
    } catch (const std::exception& error) {
        SPDK_ERRLOG("Invalid dma_payload_pool_mb setting: %s\n", error.what());
        return -EINVAL;
    }
    if (budget_mb < minimum_pool_mb || budget_mb > maximum_pool_mb) {
        SPDK_ERRLOG("dma_payload_pool_mb must be between %zu and %zu MiB\n",
                    minimum_pool_mb, maximum_pool_mb);
        return -EINVAL;
    }
    const size_t blocks_total = (budget_mb * 1024 * 1024) / block_size;
    const size_t blocks_per_shard = blocks_total / cores.size();
    if (!blocks_per_shard) {
        SPDK_ERRLOG("DMA payload budget %zu MiB cannot reserve one 4 MiB buffer per Shard (%zu Shards)\n",
                    budget_mb, cores.size());
        return -EINVAL;
    }

    try {
        _payload_pools.reserve(cores.size());
        for (uint32_t shard = 0; shard < cores.size(); ++shard) {
            const auto core = cores[shard];
            auto pool = std::make_shared<runtime::memory::dma_buffer_pool>(
                runtime::memory::dma_buffer_pool::config{
                    .owner_shard = shard,
                    .numa_node = static_cast<int>(spdk_env_get_socket_id(core)),
                    .block_size = block_size,
                    .block_count = blocks_per_shard,
                    .alignment = 4096,
                    .name = "payload_dma_shard_" + std::to_string(shard),
                    .range_reads = true});
            if (!pool->init()) {
                SPDK_ERRLOG("Failed to reserve %zu MiB DMA payload pool on Shard %u (core %u)\n",
                            blocks_per_shard * block_size / (1024 * 1024), shard, core);
                _payload_pools.clear();
                return -ENOMEM;
            }
            _payload_pools.push_back(std::move(pool));
        }
    } catch (const std::exception& error) {
        SPDK_ERRLOG("Failed to initialize DMA payload pools: %s\n", error.what());
        _payload_pools.clear();
        return -ENOMEM;
    }
    return 0;
}
void osd_app::start() {
    remove_bdev_config();
    core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(), "osd");
    _runtime_started = true;
    if (_shutdown_requested) return request_stop();
    if (!buffer_pool_init(core_sharded::get_shard_cores())) {
        fail("initialize Shard-local record buffers", -ENOMEM);
        return;
    }
    if (!_config.mkfs) {
        const int rc = init_payload_pools();
        if (rc) {
            fail("initialize bounded DMA payload pools", rc);
            return;
        }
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
            !chunkserver::config::write_state(_config.directory + "/osd_uuid", _uuid) ||
            !chunkserver::config::write_state(_config.directory + "/core_size",
                                             std::to_string(_config.cores))) {
            return fail("save LocalStore shard layout", -EIO);
        }
        SPDK_NOTICELOG("mkfs done\n");
        return request_stop();
    }
    if (_shutdown_requested) return request_stop();

    _monitor = std::make_shared<controlplane>();
    msg::OSDInfoReply inventory;
    inventory.set_uuid(_uuid);
    spdk_uuid incarnation{};
    spdk_uuid_generate(&incarnation);
    char identifier[SPDK_UUID_STRING_LEN]{};
    if (spdk_uuid_fmt_lower(identifier, sizeof(identifier), &incarnation))
        return fail("generate management startup ID", -EIO);
    inventory.set_startup_id(identifier);
    inventory.set_shard_count(core_sharded::get_core_sharded().count());
    if (auto* device = spdk_bdev_get_by_name(_bdev_name.c_str())) {
        const auto bytes = spdk_bdev_get_num_blocks(device) * spdk_bdev_get_block_size(device);
        inventory.set_device_bytes(bytes);
    }
    _startup_io = true;
    _monitor->start_management(_config.settings.get<std::string>("osd_management_address"),
            std::move(inventory), _config.directory + "/monitor_fence",
            [this](const auto& snapshot, auto& effective) { return apply_cluster_config(snapshot, effective); },
            [this](int id) { start_assigned_osd(id); }, [this](bool listening) {
        _startup_io = false;
        if (!listening) return fail("start OSD management listener", -EADDRINUSE);
        if (_shutdown_requested) request_stop();
    });
}

int osd_app::apply_cluster_config(const msg::ConfigResponse& snapshot,
                                  std::map<std::string, std::string>& effective) {
    const auto limit = snapshot.values().find(connect_cache::max_in_flight_config_key);
    if (limit == snapshot.values().end()) return -EBADMSG;
    const auto max_in_flight = connect_cache::validate_max_in_flight_config(limit->second);
    if (!max_in_flight) return -EBADMSG;
    const auto slow = snapshot.values().find(object_store::slow_io_config_key);
    if (slow == snapshot.values().end()) return -EBADMSG;
    const auto threshold = object_store::validate_slow_io_config(slow->second);
    if (!threshold) return -EBADMSG;
    effective[object_store::slow_io_config_key] = slow->second;
    object_store::set_slow_io_warn_us(*threshold);
    if (!_connections) {
        _config.settings.put(connect_cache::max_in_flight_config_key, *max_in_flight);
        effective[connect_cache::max_in_flight_config_key] = limit->second;
    }
    return 0;
}

void osd_app::start_assigned_osd(int id) {
    _connections = std::make_shared<connect_cache>(core_sharded::get_core_sharded(), _config.settings, _payload_pools);
    _monitor->set_connections(_connections);
    start_pg(id);
}

void osd_app::start_pg(int id) {
    _startup_io = true;
    _pg = std::make_shared<pg_lifecycle>(id, _connections, _timing.heartbeat, _timing.lease,
                                        _timing.election, _payload_pools, _repair_interval_ms);
    _monitor->set_pg_lifecycle(_pg);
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
    observability::tracing::initialize();
    try {
        const auto port = _config.settings.get<uint16_t>("metrics_port", 0);
        if (port) {
            const auto address = _config.settings.get<std::string>("metrics_address", "0.0.0.0");
            _metrics = std::make_unique<metrics_components>(
                address + ":" + std::to_string(port), _bdev_name.c_str());
        }
    } catch (const std::exception& error) {
        SPDK_WARNLOG("Cannot start metrics: %s\n", error.what());
    }
    if (_ready_fd >= 0 && !_metrics && _config.settings.get<uint16_t>("metrics_port", 0) != 0) {
        return fail("start required Metrics listener", -EADDRINUSE);
    }

    const auto count = core_sharded::get_core_sharded().count();
    _listeners.resize(count, _payload_pools);
    _services.resize(count);
    _spdk_metrics_pollers.resize(count);
    _startup_io = true;
    on_shards([this](uint32_t shard, auto done) {
        if (_metrics) {
            _spdk_metrics_pollers[shard] = spdk_poller_register_named([](void* arg) {
                auto& app = *static_cast<osd_app*>(arg);
                try {
                    const bool sample_device = spdk_env_get_current_core() == core_sharded::get_shard_cores().front();
                    if (sample_device) {
                        app._metrics->transport.sample_rdma();
                        app._metrics->execution.sample_dma_buffer_pools(app._payload_pools);
                    }
                    app._metrics->execution.sample();
                    if (sample_device) app._metrics->device.sample();
                } catch (...) {
                    // Sampling is best-effort.
                }
                return static_cast<int>(SPDK_POLLER_IDLE);
            }, this, 500'000, "spdk_metrics_poller");
        }
        try {
            _services[shard] = std::make_unique<dataplane>(&_pg->local(shard), _listeners);
            const auto data_services = _services[shard]->services();
            _listeners.start_shard(shard, _config.directory, _config.settings, data_services);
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
        publish_inventory();
    });
}

void osd_app::publish_inventory() {
    const auto& cores = core_sharded::get_shard_cores();
    std::map<uint32_t, pg::core_shard_map> ports;
    for (uint32_t shard = 0; shard < _listeners.count(); ++shard) {
        ports.emplace(shard, pg::core_shard_map{_listeners.port(shard), cores[shard], shard,
                                               _listeners.endpoints(shard)});
    }
    const auto rc = _monitor->publish_inventory(_listeners.address(), ports,
        _config.settings.get<std::string>("osd_host", ""));
    if (rc) return fail("publish OSD inventory", rc);
    if (_ready_fd >= 0) {
        const char ready = 'R';
        const auto result = ::send(_ready_fd, &ready, sizeof(ready), MSG_NOSIGNAL);
        ::close(std::exchange(_ready_fd, -1));
        if (result != sizeof(ready)) fail("report launcher readiness", -EIO);
    }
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
    case stop_step::drain: {
        if (_monitor) {
            _monitor->stop_management();
            _monitor->quiesce();
        }
        _stop_step = stop_step::connections;
        auto* drained = new utils::multi_complete(3, 3,
          [this](void*, int result) { resume_stop(result); }, nullptr);
        if (_listeners.count()) {
            on_shards([this](uint32_t shard, auto done) {
                spdk_poller_unregister(&_spdk_metrics_pollers[shard]);
                _listeners.stop_shard(shard, [done = std::move(done)] { done(0); });
            }, [drained](int result) { drained->complete(result); });
        } else drained->complete(0);
        if (_monitor) _monitor->stop([drained] { drained->complete(0); });
        else drained->complete(0);
        if (_pg) _pg->stop(utils::complete_done, drained);
        else drained->complete(0);
        return;
    }
    case stop_step::connections:
        _listeners.stop_write_rings();
        _stop_step = stop_step::storage;
        if (_connections) return _connections->stop([this] { resume_stop(0); });
        [[fallthrough]];
    case stop_step::storage:
        _stop_step = stop_step::done;
        _connections.reset();
        _services.clear();
        _monitor.reset();
        _pg.reset();
        observability::tracing::shutdown();
        _metrics.reset();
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
