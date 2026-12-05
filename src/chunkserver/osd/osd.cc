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
#include "spdk/stdinc.h"
#include "spdk/env.h"
#include "spdk/event.h"
#include "spdk/log.h"
#include "spdk/string.h"
#include "spdk/uuid.h"

#include "pg/manager.h"
#include "config/config.h"
#include "log/config.h"
#include "osd/osd_service.h"
#include "transport/rpc/server.h"
#include "transport/rpc/connect_cache.h"
#include "localstore/core/blob_manager.h"
#include "localstore/storage_manager.h"
#include "observability/data_statistics.h"
#include "runtime/get_core.h"
#include "mon_client.h"
#include "transport/tcp/server.h"
#include "observability/metrics.h"
#include "observability/tracing.h"

#include <spdk/string.h>

#include <boost/property_tree/ptree.hpp>
#include <csignal>
#include <dirent.h>
#include <ifaddrs.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <optional>
#include <sys/stat.h>
#include <sys/types.h>
#include <regex>
#include <sys/sysinfo.h>
#include <string.h>

enum class stop_state {
    data_statistics = 1,
    monitor_client,
    pg_manager,
    connection_cache,
    rpc_server,
    blobstore
};

typedef struct
{
	/* the server's node ID */
	int node_id;
	std::string bdev_disk;
	std::string osd_addr;
	std::string osd_uuid;
	std::string osd_local_dir;
    std::string transport_mode{"rdma"};
    std::vector<monitor::client::endpoint> monitors{};
    std::vector<std::unique_ptr<msg::rdma::server>> rpc_servers{};
    std::vector<std::unique_ptr<msg::tcp::server>> tcp_rpc_servers{};
    std::vector<uint16_t> rpc_ports{};
    // Owned by each data shard, independent of whether any Raft PG exists.
    std::vector<spdk_poller*> metrics_pollers{};
    std::function<void(bool)> rpc_servers_started_cb{};
    bool is_server_error{false};
    size_t server_control_counter{0};
    boost::property_tree::ptree pt{};
    spdk_thread *cur_thread;
    std::string bdev_addr;
    std::string bdev_type;
    uint32_t bdev_cache_mb{0};
    int raft_heartbeat_period_time_msec;
    int raft_lease_time_msec;
    int raft_election_timeout_msec;
    std::string metrics_address{"0.0.0.0"};
    uint16_t metrics_port{0};
    std::shared_ptr<observability::Metrics> metrics{};
} server_t;

static const char* g_json_conf{nullptr};
static bool g_mkfs{false};
static bool g_force{false};
static const char *g_uuid{nullptr};
static std::string g_bdev_type;
int g_id{-1};
int g_pid_fd = -1;

static std::unique_ptr<google::protobuf::Service> global_replication_service{nullptr};
static std::unique_ptr<::osd_service> global_osd_service{nullptr};
static std::shared_ptr<::connect_cache> global_conn_cache{nullptr};
static std::shared_ptr<::pg_manager> global_pm{nullptr};
static std::shared_ptr<monitor_client> g_monitor_client{nullptr};
static server_t osd_server{};
static int osd_exit_code{0};
static stop_state cur_stop_state{stop_state::data_statistics};

static std::string g_conf_path = "/var/lib/omnistore";
static std::string g_local_state_path;
static int g_core_num = 2;
static constexpr const char *k_osd_data_dir_key = "osd_data_dir";
static constexpr const char *k_osd_local_dir_key = "osd_local_dir";
static constexpr const char *k_bdev_type_key = "bdev_type";
static constexpr const char *k_osd_no_huge_key = "osd_no_huge";
static constexpr const char *k_osd_mem_size_mb_key = "osd_mem_size_mb";
static constexpr const char *k_osd_iobuf_small_pool_count_key = "osd_iobuf_small_pool_count";
static constexpr const char *k_osd_iobuf_large_pool_count_key = "osd_iobuf_large_pool_count";

static int save_rpc_port(uint32_t shard_id, uint32_t port);
static std::optional<uint32_t> get_rpc_port(uint32_t shard_id);

static void
osd_usage(void) {
    printf("--------------- osd options --------------------\n");
    printf("-C, --conf <osd json config file> path to json config file\n");
    printf("-f, --mkfs    create new osd disk\n");
    printf("-F, --force   force to mkfs\n");
    printf("-I, --id <osd id> the osd id\n");
	printf("-U, --uuid <uuid> optional uuid of the osd, used with --mkfs; generated when omitted\n");
    printf("-S, --core-num <num> the number of cpu core\n");
    printf("-N, --numa-node <id> the id of numa node\n");
}

static struct option g_cmdline_opts[] = {
#define OSD_OPTION_CONF 'C'
	{
		.name = "conf",
		.has_arg = 1,
		.flag = NULL,
		.val = OSD_OPTION_CONF,
	},
#define OSD_OPTION_MKFS 'f'
	{
		.name = "mkfs",
		.has_arg = 0,
		.flag = NULL,
		.val = OSD_OPTION_MKFS,
	},
#define OSD_OPTION_FORCE 'F'
	{
		.name = "force",
		.has_arg = 0,
		.flag = NULL,
		.val = OSD_OPTION_FORCE,
	},
#define OSD_OPTION_ID 'I'
	{
		.name = "id",
		.has_arg = 1,
		.flag = NULL,
		.val = OSD_OPTION_ID,
	},
#define OSD_OPTION_UUID 'U'
	{
		.name = "uuid",
		.has_arg = 1,
		.flag = NULL,
		.val = OSD_OPTION_UUID,
	},
#define OSD_OPTION_CORE_NUM 'S'
	{
		.name = "core-num",
		.has_arg = 1,
		.flag = NULL,
		.val = OSD_OPTION_CORE_NUM,
	},
#define OSD_OPTION_NUMA_NODE 'N'
	{
		.name = "numa-node",
		.has_arg = 1,
		.flag = NULL,
		.val = OSD_OPTION_NUMA_NODE,
	},
	{
		.name = NULL
	}
};

static void
save_pid(const char *pid_path)
{
    int fd;
    struct flock lock;

    fd = open(pid_path, O_RDWR | O_CREAT, 0666);
    if (fd == -1){
        fprintf(stderr, "Couldn't create pid file '%s': %s\n", pid_path, strerror(errno));
        exit(EXIT_FAILURE);
        return;
    }

    lock.l_type = F_WRLCK;
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0;

    if(fcntl(fd, F_SETLK, &lock) == -1){
        if (errno == EACCES || errno == EAGAIN){
            std::cerr << "The osd " << g_id << " has been started." << std::endl;
        } else {
            perror("fcntl");
        }
        close(fd);
        exit(EXIT_FAILURE);
        return;
    }

    std::string pid = std::to_string(getpid());
    ssize_t bytes_written = write(fd, pid.c_str(), pid.size());
    if (bytes_written == -1)
    {
        std::cerr << "failed to write pid file" << std::endl;
        close(fd);
        exit(EXIT_FAILURE);
        return;
    }
    g_pid_fd = fd;
}

static int
osd_parse_arg(int ch, char *arg)
{
	switch (ch) {
    case OSD_OPTION_CONF:
        g_json_conf = arg;
        break;
    case OSD_OPTION_MKFS:
        g_mkfs = true;
        break;
    case OSD_OPTION_FORCE:
        g_force = true;
        break;
    case OSD_OPTION_ID:
        g_id = atoi(arg);
        break;
    case OSD_OPTION_UUID:
        g_uuid = arg;
        break;
    case OSD_OPTION_CORE_NUM:
        g_core_num = atoi(arg);
        break;
    case OSD_OPTION_NUMA_NODE:
        utils::g_numa_node = atoi(arg);
        break;
	default:
        osd_usage();
		return -EINVAL;
	}
	return 0;
}

static void on_rpc_server_started(void* arg1, void* arg2) {
    bool is_ok = !!arg1;
    auto* server = reinterpret_cast<server_t*>(arg2);
    if (server->is_server_error) {
        return;
    }

    if (not is_ok) {
        server->is_server_error = true;
        server->rpc_servers_started_cb(false);
        return;
    }

    ++(server->server_control_counter);
    if (server->server_control_counter == core_sharded::system::capacity()) {
        server->rpc_servers_started_cb(true);
    }
}

static void create_rpc_server(void* arg1, void* arg2) {
    auto* server = reinterpret_cast<server_t*>(arg1);
    auto shard_id = core_sharded::get_core_sharded().this_shard_id();

    if (server->transport_mode == "tcp") {
        auto opts = msg::tcp::server::options::make_options(server->pt);
        opts->bind_address = server->pt.get<std::string>(
          "tcp_bind_address",
          server->pt.get<std::string>("msg_tcp_bind_address", "0.0.0.0"));
        auto saved_port = get_rpc_port(shard_id);
        // Let the kernel allocate a free port on first boot. Picking randomly
        // from 9000..10000 could collide with the metrics listener on 9100.
        opts->port = saved_port.value_or(0);
        bool is_ok = false;
        try {
            server->tcp_rpc_servers.at(shard_id) = std::make_unique<msg::tcp::server>(opts);
            auto* rpc_srv = server->tcp_rpc_servers.at(shard_id).get();
            rpc_srv->create_listener(opts->port);
            rpc_srv->add_service(global_replication_service.get());
            rpc_srv->add_service(static_cast<osd::rpc_service_osd*>(global_osd_service.get()));
            rpc_srv->add_service(static_cast<osd::internal_rpc_service_osd*>(global_osd_service.get()));
            rpc_srv->start();
            server->rpc_ports.at(shard_id) = rpc_srv->listen_port();
            if (save_rpc_port(shard_id, rpc_srv->listen_port()) != 0) {
                SPDK_WARNLOG(
                  "Save TCP rpc port %u for shard %u failed\n",
                  rpc_srv->listen_port(),
                  shard_id);
            }
            if (server->osd_addr.empty()) {
                server->osd_addr = server->pt.get<std::string>(
                  "osd_address",
                  server->pt.get<std::string>("tcp_advertise_address", opts->bind_address));
            }
            is_ok = true;
            SPDK_NOTICELOG(
              "Started TCP rpc server on core %d, shard id %d, listen port is %d\n",
              ::spdk_env_get_current_core(),
              shard_id,
              rpc_srv->listen_port());
        } catch (const std::exception& e) {
            SPDK_ERRLOG(
              "ERROR: Create TCP rpc server on core %d failed, %s\n",
              ::spdk_env_get_current_core(),
              e.what());
        }

        auto* evt = ::spdk_event_allocate(
          core_sharded::system::first_core(),
          on_rpc_server_started,
          is_ok ? reinterpret_cast<void*>(1) : nullptr,
          server);
        ::spdk_event_call(evt);
        return;
    }

    auto opts = msg::rdma::server::make_options(server->pt);
    auto saved_port = get_rpc_port(shard_id);
    opts->port = saved_port.value_or(utils::get_random_port());
    SPDK_NOTICELOG(
      "Starting rpc server on core %d, shard id %d, listen port is %d\n",
      ::spdk_env_get_current_core(), shard_id, opts->port);

    msg::rdma::server* rpc_srv{nullptr};
    bool is_ok = false;
    try {
        server->rpc_servers.at(shard_id) = std::make_unique<msg::rdma::server>(core_sharded::get_thread(shard_id), opts);
        rpc_srv = server->rpc_servers.at(shard_id).get();
        SPDK_NOTICELOG("Created rpc server on core %d\n", shard_id);
    } catch (const std::exception& e) {
        SPDK_ERRLOG("ERROR: Create rpc server on core %d failed, %s\n", ::spdk_env_get_current_core(), e.what());
        goto run_cb;
    }

    while (1) {
        try {
            rpc_srv->create_listener(opts->port);
            rpc_srv->start();
            server->rpc_ports.at(shard_id) = rpc_srv->listen_port();
            SPDK_NOTICELOG("Started rpc server on core %d\n", shard_id);
            if(save_rpc_port(shard_id, opts->port) != 0){
                SPDK_WARNLOG("Save rpc port %u for shard %u failed\n", opts->port, shard_id);
            }
            break;
        } catch (const msg::rdma::bindException& ) {
            if(saved_port.has_value() && opts->port == saved_port.value()){
                SPDK_WARNLOG(
                  "Saved rpc port %u for shard %u is unavailable, fallback to random port\n",
                  opts->port, shard_id);
                saved_port.reset();
            }
            opts->port = utils::get_random_port();
            continue;
        } catch (const std::exception& e) {
            SPDK_ERRLOG("ERROR: Create rpc server failed, %s\n", e.what());
            goto run_cb;
        }
    }

    is_ok = true;
    server->osd_addr = opts->bind_address;
    server->rpc_servers.at(shard_id)->add_service(global_replication_service.get());
    server->rpc_servers.at(shard_id)->add_service(static_cast<osd::rpc_service_osd*>(global_osd_service.get()));
    server->rpc_servers.at(shard_id)->add_service(static_cast<osd::internal_rpc_service_osd*>(global_osd_service.get()));

run_cb:
    auto* evt = ::spdk_event_allocate(
      core_sharded::system::first_core(),
      on_rpc_server_started,
      is_ok ? reinterpret_cast<void*>(1) : nullptr,
      server);
    ::spdk_event_call(evt);
}

static void service_init(pg_manager* pm, server_t *server, std::function<void(bool)> cb) {
    g_data_statistics = std::make_shared<data_statistics>();
	global_replication_service = global_pm->make_replication_service();
    observability::tracing::initialize();
    if (server->metrics_port != 0) {
        try {
            const auto address = server->metrics_address + ":" + std::to_string(server->metrics_port);
            server->metrics = std::make_shared<observability::Metrics>(address);
            observability::set_global(server->metrics.get());
            observability::set_spdk_bdev_name(server->bdev_disk.c_str());
            SPDK_NOTICELOG("ChunkServer metrics endpoint started at %s\n", address.c_str());
        } catch (const std::exception& e) {
            SPDK_ERRLOG("failed to start ChunkServer metrics endpoint: %s\n", e.what());
        }
    }
    global_osd_service = std::make_unique<::osd_service>(global_pm.get(), g_monitor_client);

    const auto shard_count = core_sharded::system::capacity();
    server->metrics_pollers.assign(shard_count, nullptr);
    if (server->metrics) {
        for (uint32_t shard_id = 0; shard_id < shard_count; ++shard_id) {
            core_sharded::get_core_sharded().invoke_on(shard_id, [server, shard_id]() {
                server->metrics_pollers[shard_id] = SPDK_POLLER_REGISTER(
                    [](void* arg) -> int {
                        observability::observe_spdk(arg != nullptr);
                        return SPDK_POLLER_IDLE;
                    },
                    // Only shard 0 samples the shared bdev; the pointer is a tag.
                    shard_id == 0 ? server : nullptr,
                    500'000);
            });
        }
    }
    server->rpc_servers.clear();
    server->tcp_rpc_servers.clear();
    server->rpc_ports.assign(shard_count, 0);
    if (server->transport_mode == "tcp") {
        server->tcp_rpc_servers.resize(shard_count);
    } else {
        server->rpc_servers.resize(shard_count);
    }
    server->server_control_counter = 0;
    server->rpc_servers_started_cb = cb;
    for (auto it = core_sharded::system::begin(); it != core_sharded::system::end(); ++it) {
        auto* evt = ::spdk_event_allocate(*it, create_rpc_server, server, nullptr);
        ::spdk_event_call(evt);
    }
}

void start_monitor(server_t* ctx) {
    monitor::client::on_response_callback_type cb =
      [] (const monitor::client::response_status s, monitor::client::request_context* req_ctx) {
            int result = s;
            if (result != err::E_SUCCESS) {
                SPDK_ERRLOG("ERROR: OSD boot failed: %s\n", err::string_status(result));
                osd_exit_code = result;
                std::raise(SIGINT);
                return;
            }

            req_ctx->this_client->start_cluster_map_poller();
            g_data_statistics->set_reporter(
              [client = g_monitor_client](std::map<std::string, utils::cluster_io>& ios) {
                  client->send_data_statistics_request(ios);
              });
      };

    std::map<uint32_t, utils::core_shard_map> sharded_ports{};
    uint32_t index = 0;
    uint32_t core_id = 0;
    uint32_t port = 0;
    SPDK_ENV_FOREACH_CORE(core_id){
        port = ctx->rpc_ports[index];
        SPDK_DEBUGLOG(
          osd,
          "core id : %u, shard_id: %u, %s rpc port: %u\n",
          core_id,
          index,
          ctx->transport_mode.c_str(),
          port);
        sharded_ports[index] = utils::core_shard_map{
          port,
          core_id,
          index};
        index++;
    }

    std::stringstream ss{};
    if (ctx->transport_mode == "tcp") {
        ss << "transport: tcp\n";
        ss << "tcp_advertise_address: " << ctx->osd_addr << "\n";
    } else {
        auto srv_opt = msg::rdma::server::make_options(ctx->pt);
        auto cli_opt = msg::rdma::client::make_options(ctx->pt);
        ss << *srv_opt << *cli_opt;
    }

    g_monitor_client->emplace_osd_boot_request(
      ctx->node_id,
      ctx->osd_addr,
      sharded_ports,
      ctx->osd_uuid,
      1024 * 1024,
      core_sharded::get_core_sharded().count(),
      ss.str(),
      std::move(cb));
}

static void pm_init(void *arg){
	server_t *server = (server_t *)arg;
    SPDK_INFOLOG(osd,
                       "OSD storage start, cpu count: %u, backend: %s\n",
                       spdk_env_get_core_count(),
                       server->bdev_disk.c_str());

    auto core_no = core_sharded::system::last_core();
    auto cpumask = core_sharded::make_cpumake(core_no);
    auto sockid = ::spdk_env_get_socket_id(core_no);
    SPDK_NOTICELOG("Start rpc client on core %d\n", core_no);
    if (server->transport_mode == "tcp") {
        global_conn_cache = std::make_shared<::connect_cache>(cpumask.get(), server->pt, sockid);
    } else {
        auto opts = msg::rdma::client::make_options(server->pt);
        global_conn_cache = std::make_shared<::connect_cache>(cpumask.get(), opts, sockid);
    }
    // Do not construct pg_manager until the Monitor has assigned the
    // logical OSD ID. The local UUID is sufficient for this registration
    // client, while PG/Raft state must always use the assigned ID.
    g_monitor_client = std::make_shared<monitor_client>(
      server->monitors,
      nullptr,
      -1,
      5,
      true,
      std::chrono::seconds{10}
    );
}

void storage_init_complete(void *arg, int rberrno){
    if(rberrno != 0){
		SPDK_ERRLOG("Failed to initialize the storage system: %s. thread id %lu\n",
            spdk_strerror(rberrno), utils::get_spdk_thread_id());
        osd_exit_code = rberrno;
        std::raise(SIGINT);
		return;
	}

    SPDK_NOTICELOG("mkfs done, thread id %lu\n", utils::get_spdk_thread_id());
    osd_exit_code = 0;
    std::raise(SIGINT);
}

static inline std::string get_bdev_disk_addr_file();

static bool save_bs_disk_space(){
    auto path = get_bdev_disk_addr_file();
    if(!std::filesystem::exists(path)){
        SPDK_ERRLOG("path %s is not exist.\n", path.c_str());
        return false;
    }

    std::ofstream ofs(path, std::ios::app);
    if(ofs.is_open()){
        for(uint32_t index = 0; index < g_bs_space.size(); index++){
            ofs << g_bs_space[index].first << " " << g_bs_space[index].second << "\n";
        }
        ofs.close();
    } else {
        SPDK_ERRLOG("path %s can not be opened.\n", path.c_str());
        return false;
    }
    return true;
}

static void get_bs_disk_space(uint32_t core_size){
    auto path = get_bdev_disk_addr_file();
    if(!std::filesystem::exists(path)){
        std::cerr << "path " << path << " is not exist" << std::endl;
        return;
    }

    std::ifstream ifs(path);

    if(!ifs.is_open()){
        return ;
    }

    std::string data;
    if(!getline(ifs, data)){
        ifs.close();
        return;
    }
    for(uint32_t index = 0; index < core_size; index++){
        std::string data;
        char *save_ctx = nullptr;
        if(!getline(ifs, data)){
            break;
        }

        auto r = spdk_strarray_from_string(data.c_str(), " ");
        if((r[0] == "" || r[0] == nullptr) || (r[1] == "" || r[1] == nullptr)){
            spdk_strarray_free(r);
            break;
        }
        uint64_t start_offset = spdk_strtoll(r[0], 10);
        uint64_t len = spdk_strtoll(r[1], 10);
        g_bs_space.push_back(std::make_pair(start_offset, len));
        spdk_strarray_free(r);
    }

    ifs.close();
}

void disk_init_complete(void *arg, int rberrno) {
    if(rberrno != 0){
		SPDK_NOTICELOG("Failed to initialize the disk: %s. thread id %lu\n",
            err::string_status(rberrno), utils::get_spdk_thread_id());
        osd_exit_code = rberrno;
        std::raise(SIGINT);
		return;
	}

    if(!save_bs_disk_space()){
        SPDK_ERRLOG("save the disk space of the blobstore failed.\n");
        osd_exit_code = -EINVAL;
        std::raise(SIGINT);
        return;
    }

    SPDK_INFOLOG(osd, "Initialize the disk completed, thread id %lu\n",
                       utils::get_spdk_thread_id());
    storage_init(storage_init_complete, arg);
}

class osd_load;
struct osd_load_ctx{
    server_t *server;
    pg_manager* pm;
    sharded<osd_load>  loads;
};

struct load_op_ctx{
    osd_load_ctx* ctx;
    osd_load* load;
    utils::context* complete;
    uint32_t shard_id;
};

class osd_load{
public:
    osd_load(std::map<std::string, struct spdk_blob*>&& log_blobs,
            std::map<std::string, object_store::container>&& object_blobs)
    : _log_blobs(std::move(log_blobs))
    , _object_blobs(std::move(object_blobs)) {}

    osd_load() {}

    void set_blobs(std::map<std::string, struct spdk_blob*>&& log_blobs,
            std::map<std::string, object_store::container>&& object_blobs) {
        _log_blobs = std::move(log_blobs);
        _object_blobs = std::move(object_blobs);
    }

    void start_load(uint32_t shard_id, utils::context* complete, osd_load_ctx* ctx){
        iter_start();
        if(iter_is_end()){
            complete->complete(0);
            return;
        }
        auto pg = iter->first;
        struct spdk_blob* blob = iter->second;
        uint64_t pool_id;
        uint64_t pg_id;
        if(!pg_to_id(pg, pool_id, pg_id)){
            complete->complete(err::E_INVAL);
            return;
        }

        object_store::container objects;
        auto iter = _object_blobs.find(pg);
        if(iter != _object_blobs.end()){
            objects = std::move(iter->second);
        }

        auto blob_size = spdk_blob_get_num_clusters(blob) * spdk_bs_get_cluster_size(global_blobstore(shard_id));
        SPDK_INFOLOG(osd, "load blob, blob id %ld blob size %lu\n", spdk_blob_get_id(blob), blob_size);
        load_op_ctx *op_ctx = new load_op_ctx{.ctx = ctx, .load = this,
                                            .complete = complete, .shard_id = shard_id};
        ctx->pm->load_partition(shard_id, pool_id, pg_id, blob, std::move(objects), start_continue, op_ctx);
    }

    static void start_continue(void *arg, int lerrno){
        load_op_ctx* ctx = (load_op_ctx *)arg;
        if(lerrno){
            ctx->complete->complete(lerrno);
            delete ctx;
            return;
        }

        auto iter = ctx->load->iter_next();
        if(!ctx->load->iter_is_end()){
            auto pg = iter->first;
            struct spdk_blob* blob = iter->second;
            uint64_t pool_id;
            uint64_t pg_id;
            if(!ctx->load->pg_to_id(pg, pool_id, pg_id)){
                ctx->complete->complete(err::E_INVAL);
                delete ctx;
                return;
            }

            SPDK_INFOLOG(osd, "pg %s\n", pg.c_str());
            object_store::container objects;
            auto it = ctx->load->_object_blobs.find(pg);
            if(it != ctx->load->_object_blobs.end()){
                objects = std::move(it->second);
            }

            ctx->ctx->pm->load_partition(ctx->shard_id, pool_id, pg_id, blob, std::move(objects), start_continue, ctx);
            return;
        }

        ctx->complete->complete(0);
        delete ctx;
    }

    void iter_start() {
        iter = _log_blobs.begin();
    }

    std::map<std::string, struct spdk_blob*>::iterator iter_next(){
        iter++;
        return iter;
    }
    bool iter_is_end() { return iter == _log_blobs.end(); }

    std::map<std::string, object_store::container>::iterator find_objects(std::string pg){
        return _object_blobs.find(pg);
    }

    bool pg_to_id(std::string pg, uint64_t& pool_id, uint64_t& pg_id){
        auto pos = pg.find(".");
        if(pos == std::string::npos)
            return false;

        try{
            std::string val1 = pg.substr(0, pos);
            std::string val2 = pg.substr(pos + 1, pg.size());
            pool_id = stoull(val1);
            pg_id = stoull(val2);
        }
        catch (std::invalid_argument){
            return false;
        }
        return true;
    }
public:

    std::map<std::string, struct spdk_blob*> _log_blobs;
    std::map<std::string, object_store::container> _object_blobs;
    std::map<std::string, struct spdk_blob*>::iterator iter;
};

struct pm_load_context : public utils::context{
    server_t *server;
    pg_manager* pm;

    pm_load_context(server_t *_server, pg_manager* _pm)
    : server(_server)
    , pm(_pm) {}

    static void osd_load_done(void *arg){
        osd_load_ctx* ctx = (osd_load_ctx* )arg;
        // The monitor client may start polling before UUID registration and
        // before the local PG logs finish loading.  Populate its durable PG
        // map only after pg_manager::start() has restored every local
        // Raft group, so the first cluster-map response can activate them.
        g_monitor_client->load_pgs();
        service_init(ctx->pm, ctx->server, [ctx] (bool is_ok) {
            if (not is_ok) {
                SPDK_ERRLOG("service init failed\n");
                osd_exit_code = err::E_INVAL;
                delete ctx;
                std::raise(SIGINT);
            }

            start_monitor(ctx->server);
            delete ctx;
        });
    };

    void finish(int r) override {
		if(r != 0){
            SPDK_ERRLOG("load osd failed: %s\n", spdk_strerror(r));
            osd_exit_code = r;
            std::raise(SIGINT);
			return;
		}

        osd_load_ctx* ctx = new osd_load_ctx{.server = server, .pm = pm};
        ctx->loads.start();
        uint32_t shard_id = 0;

        auto cur_thread = spdk_get_thread();
        auto load_done = [this, cur_thread](void *arg, int lerrno){
            osd_load_ctx* ctx = (osd_load_ctx* )arg;

            ctx->loads.stop();
            SPDK_INFOLOG(osd, "osd load done.\n");
            if(lerrno != 0){
                SPDK_ERRLOG("load osd failed: %s\n", spdk_strerror(lerrno));
                delete ctx;
                osd_exit_code = lerrno;
                std::raise(SIGINT);
                return;
            }
            if(spdk_get_thread() != cur_thread){
                spdk_thread_send_msg(cur_thread, osd_load_done, arg);
            } else {
                osd_load_done(arg);
            }
        };
        auto shard_num = core_sharded::get_core_sharded().count();
        utils::multi_complete *complete = new utils::multi_complete(shard_num, shard_num, load_done, ctx);

        auto &shard = core_sharded::get_core_sharded();
        for(shard_id = 0; shard_id < shard_num; shard_id++){
            shard.invoke_on(
              shard_id,
              [this, shard_id, ctx, complete](){
                auto &blobs = global_blob_tree(shard_id);
                std::map<std::string, struct spdk_blob*> log_blobs = std::exchange(blobs.log_blobs, {});
                std::map<std::string, object_store::container> object_blobs = std::exchange(blobs.object_blobs, {});
                ctx->loads.on_shard(shard_id).set_blobs(std::move(log_blobs), std::move(object_blobs));

                ctx->loads.on_shard(shard_id).start_load(shard_id, complete, ctx);
              });
        }
    }
};

static void osd_service_load(void *arg){
	server_t *server = (server_t *)arg;
	pm_init(arg);
	if (server->osd_uuid.empty()) {
		SPDK_ERRLOG("OSD local storage did not contain a UUID; refusing to register an unidentified OSD\n");
		osd_exit_code = -EINVAL;
		std::raise(SIGINT);
		return;
	}

	// The logical OSD ID belongs to the cluster and is not needed to load the
	// local blobstore. Register the durable UUID first, then create the PG/Raft
	// manager with the ID assigned by the Monitor.
	g_monitor_client->start();
	g_monitor_client->emplace_apply_id_request(
	  server->osd_uuid,
	  [server](const monitor::client::response_status status,
            monitor::client::request_context* req_ctx) {
	      if (status != monitor::client::response_status::ok) {
	          SPDK_ERRLOG("OSD UUID registration failed for %s\n", server->osd_uuid.c_str());
          osd_exit_code = -EINVAL;
          std::raise(SIGINT);
          return;
      }

      auto* response = std::get_if<
        std::unique_ptr<monitor::client::apply_id_response>>(&req_ctx->response_data);
      if (response == nullptr || !response->get() || response->get()->id < 0) {
          SPDK_ERRLOG("Monitor returned an invalid OSD ID for UUID %s\n", server->osd_uuid.c_str());
          osd_exit_code = -EINVAL;
          std::raise(SIGINT);
          return;
      }

      const int assigned_id = response->get()->id;
      server->node_id = assigned_id;
      // Keep the legacy global in sync for logs and external code paths that
      // still refer to the current logical OSD ID.
      g_id = assigned_id;
      g_monitor_client->set_osd_id(assigned_id);

      global_pm = std::make_shared<pg_manager>(
        server->node_id,
        global_conn_cache,
        server->raft_heartbeat_period_time_msec,
        server->raft_lease_time_msec,
        server->raft_election_timeout_msec);
      g_monitor_client->set_pg_manager(global_pm);

      auto* load_ctx = new pm_load_context{server, global_pm.get()};
      global_pm->start(load_ctx, g_monitor_client);
  });
}

void storage_load_complete(void *arg, int rberrno){
    SPDK_INFOLOG(osd, "storage load done, thread id %lu\n", utils::get_spdk_thread_id());
    if(rberrno != 0){
		SPDK_ERRLOG("Failed to initialize the storage system: %s\n", spdk_strerror(rberrno));
        osd_exit_code = rberrno;
        std::raise(SIGINT);
		return;
	}

    osd_service_load(arg);
}

void disk_load_complete(void *arg, int rberrno){
    if(rberrno != 0){
		SPDK_NOTICELOG("Failed to initialize the disk: %s. thread id %lu\n",
            err::string_status(rberrno), utils::get_spdk_thread_id());
        osd_exit_code = rberrno;
        std::raise(SIGINT);
		return;
	}

    server_t *server = (server_t *)arg;
    SPDK_INFOLOG(osd, "load blobstore done, uuid %s, thread id %lu\n",
                       server->osd_uuid.c_str(), utils::get_spdk_thread_id());

    storage_load(storage_load_complete, arg);
}

static inline std::string get_bdev_json_file_name(){
    std::string file_name = "/var/tmp/osd_bdev_" + std::to_string(getpid()) + ".json";
    return file_name;
}

static inline std::string get_bdev_disk_addr_file() {
    // Create this file during cluster deployment and write disk address into it
    std::string file_name = g_local_state_path + "/disk";
    return  file_name;
}

static inline std::string get_bdev_type_file() {
    // Create this file during cluster deployment and write disk address into it
    std::string file_name = g_local_state_path + "/bdev_type";
    return  file_name;
}


static std::optional<std::string> get_file_data(const std::string &file_name){
    if(!std::filesystem::exists(file_name)){
        return std::nullopt;
    }
    std::ifstream ifs(file_name);

    if(!ifs.is_open()){
        return std::nullopt;
    }

    std::string data;
    if(!getline(ifs, data)){
        ifs.close();
        return std::nullopt;
    }

    ifs.close();
    return data;
}

static bool is_supported_bdev_type(const std::string &type) noexcept {
    return type == "aio" || type == "uring" || type == "nvme";
}

static bool save_file_data(const std::string &file_name, const std::string &data) {
    std::ofstream ofs(file_name, std::ios::trunc);
    if (!ofs.is_open()) {
        return false;
    }

    ofs << data << '\n';
    return static_cast<bool>(ofs);
}

static void remove_bdev_json_file(){
    std::string bdev_json_file = get_bdev_json_file_name();
    if(std::filesystem::exists(bdev_json_file)){
        remove(bdev_json_file.c_str());
    }
}

static void storage_started(server_t *server) {
    remove_bdev_json_file();
    if(server->bdev_type == "nvme")
        server->bdev_disk = server->bdev_disk + "n1";
    if (server->bdev_cache_mb) server->bdev_disk += "-cached";

    if (!buffer_pool_init()) {
        // Do not enter mkfs/load with a null mempool. In particular, an
        // optional cache must not turn a bounded-memory failure into SIGSEGV.
        core_sharded::get_core_sharded().stop();
        spdk_app_stop(-ENOMEM);
        return;
    }
    SPDK_INFOLOG(osd, "buffer_pool_init done, current g_mkfs is %d\n", g_mkfs);
    if (g_mkfs) {
        // Initialize log disk
        SPDK_INFOLOG(osd, "start calling blobstore_init\n");
        blobstore_init(server->bdev_disk, server->osd_uuid, g_force,
                disk_init_complete, server);
        return;
    }

    SPDK_INFOLOG(osd, "start calling blobstore_load\n");
    blobstore_load(server->bdev_disk, disk_load_complete, server, &(server->osd_uuid));
}

static void on_app_started(void* arg) {
    auto core_begin = core_sharded::system::begin();
    core_sharded::construct(core_begin, core_sharded::system::capacity(), "osd");
    auto* server = reinterpret_cast<server_t*>(arg);
    storage_started(server);
// #ifndef DEBUG
// #else
//     if (g_mkfs) {
//         storage_started(server);
//     } else {
//         storage_load_complete(server, 0);
//     }
// #endif
}

static void save_bdev_json(std::string& bdev_json_file, server_t& server){
    std::ofstream ofs(bdev_json_file);

    if(ofs.is_open()){
        ofs << "{\n";
        ofs << "    \"subsystems\": [\n";
        ofs << "       {\n";
        ofs << "         \"subsystem\": \"bdev\",\n";
        ofs << "         \"config\": [\n";
        ofs << "             {\n";
      if(server.bdev_type == "nvme"){
        ofs << "               \"method\": \"bdev_nvme_attach_controller\",\n";
        ofs << "               \"params\": {\n";
        ofs << "                  \"name\": \"";
        ofs << server.bdev_disk;
        ofs << "\",\n";
        ofs << "                  \"trtype\": \"pcie\",\n";
        ofs << "                  \"traddr\": \"";
      }else if (server.bdev_type == "uring") {
        ofs << "               \"method\": \"bdev_uring_create\",\n";
        ofs << "               \"params\": {\n";
        ofs << "                  \"name\": \"";
        ofs << server.bdev_disk;
        ofs << "\",\n";
        ofs << "                  \"block_size\": 512,\n";
        ofs << "                  \"filename\": \"";
      }else{
        ofs << "               \"method\": \"bdev_aio_create\",\n";
        ofs << "               \"params\": {\n";
        ofs << "                  \"name\": \"";
        ofs << server.bdev_disk;
        ofs << "\",\n";
        ofs << "                  \"block_size\": 512,\n";
        ofs << "                  \"filename\": \"";
      }
        ofs << server.bdev_addr;
        ofs << "\"\n";
        ofs << "               }\n";
        ofs << "             }\n";
        if (server.bdev_cache_mb) {
            // Native OCF owns cache coherence/eviction. Never use write-back:
            // the existing Immutable/Raft flush barriers must reach the core.
            const auto core = server.bdev_disk + (server.bdev_type == "nvme" ? "n1" : "");
            ofs << ",{\"method\":\"bdev_malloc_create\",\"params\":{"
                << "\"name\":\"" << core << "-cache-memory\",\"block_size\":512,"
                << "\"num_blocks\":" << uint64_t(server.bdev_cache_mb) * 2048 << "}},\n"
                << "{\"method\":\"bdev_ocf_create\",\"params\":{"
                << "\"name\":\"" << core << "-cached\",\"mode\":\"wt\","
                << "\"cache_line_size\":64,\"cache_bdev_name\":\"" << core
                << "-cache-memory\",\"core_bdev_name\":\"" << core << "\"}}\n";
        }
        ofs << "         ]\n";
        ofs << "       }\n";
        ofs << "    ]\n";
        ofs << "}\n";
        ofs.close();
    }
}

static int from_configuration(server_t* server) {

    auto& pt = server->pt;

    if(g_mkfs){
        spdk_uuid su;
        if (g_uuid != nullptr) {
            if (spdk_uuid_parse(&su, g_uuid)) {
                std::cerr << "--uuid <uuid> must be set legal uuid\n";
                return -1;
            }
            server->osd_uuid = g_uuid;
        } else {
            spdk_uuid_generate(&su);
            char uuid[SPDK_UUID_STRING_LEN]{};
            if (spdk_uuid_fmt_lower(uuid, sizeof(uuid), &su) != 0) {
                std::cerr << "failed to generate OSD uuid\n";
                return -1;
            }
            server->osd_uuid = uuid;
        }
    }
    server->node_id = g_id;
    server->metrics_address = pt.get<std::string>("metrics_address", "0.0.0.0");
    server->metrics_port = pt.get<uint16_t>("metrics_port", 0);

    server->transport_mode = pt.get<std::string>("transport", "rdma");
    if (server->transport_mode != "rdma" && server->transport_mode != "tcp") {
        std::cerr << "transport must be 'rdma' or 'tcp'" << std::endl;
        return -1;
    }

    if (server->transport_mode == "tcp") {
        server->osd_addr = pt.get<std::string>(
          "osd_address",
          pt.get<std::string>("tcp_advertise_address", ""));
        if (server->osd_addr.empty()) {
            std::cerr << "osd_address must be set when transport is tcp" << std::endl;
            return -1;
        }
    }

    if (server->transport_mode == "rdma" && pt.count("rdma_device_name") == 0) {
        std::cerr << "rdma_device_name must be set when transport is rdma" << std::endl;
        return -1;
    }

    // The bdev name only needs to be unique inside this OSD process. It must
    // not depend on the Monitor-assigned ID, which is unavailable at startup.
    auto bdev_suffix = g_id >= 0 ? std::to_string(g_id) : std::string{"0"};
    server->bdev_disk = g_bdev_type + bdev_suffix;
    server->bdev_type = g_bdev_type;
    server->bdev_cache_mb = pt.get<uint32_t>("bdev_cache_mb", 0);
    if (server->bdev_cache_mb && (server->bdev_cache_mb < 64 || server->bdev_cache_mb > 4096)) {
        std::cerr << "bdev_cache_mb must be 0 (disabled) or 64..4096 MiB" << std::endl;
        return -1;
    }
#ifndef OMNISTORE_ENABLE_OCF
    if (server->bdev_cache_mb) {
        std::cerr << "bdev_cache_mb requires a build with OMNISTORE_ENABLE_OCF=ON" << std::endl;
        return -1;
    }
#endif

    if (pt.count("mon_host") == 0) {
        std::cerr << "No monitor cluster is specified" << std::endl;
        return -1;
    }

    auto& monitors = pt.get_child("mon_host");
    auto pos = monitors.begin();
    for(; pos != monitors.end(); pos++){
        auto mon_addr = pos->second.get_value<std::string>();
        server->monitors.emplace_back(std::move(mon_addr), utils::default_monitor_port);
    }

    if (server->monitors.empty()) {
        std::cerr << "No monitor cluster is specified" << std::endl;
        return -1;
    }

    return 0;
}

static std::string get_pid_path() {
    std::string pid_path = g_local_state_path + "/osd.pid";
    return  pid_path;
}

static void clean_file(){
    std::string pid_path = get_pid_path();

    struct flock lock;
    lock.l_type = F_UNLCK;
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0;

    if(g_pid_fd != -1){
       fcntl(g_pid_fd, F_SETLK, &lock);
       close(g_pid_fd);
    }
    unlink(pid_path.c_str());
}

static void on_blob_unloaded([[maybe_unused]] void *cb_arg, int bserrno) {
    SPDK_NOTICELOG("The blob has been unloaded, return code is %d, thread id %lu\n",
            bserrno, utils::get_spdk_thread_id());
    auto& sharded_service = core_sharded::get_core_sharded();
    SPDK_NOTICELOG("Start stopping sharded service\n");
    sharded_service.stop();
    clean_file();
    SPDK_NOTICELOG("Stop the spdk app\n");
    ::spdk_app_stop(osd_exit_code);
}

static void on_blob_closed([[maybe_unused]] void *cb_arg, int bserrno) {
    SPDK_NOTICELOG(
      "The bdev has been closed, return code is %d, thread id %lu\n",
      bserrno, utils::get_spdk_thread_id());
    SPDK_NOTICELOG("Start unloading bdev\n");
    ::blobstore_fini(on_blob_unloaded, nullptr);
}

static void on_osd_stop() noexcept;

static void on_pm_closed([[maybe_unused]] void *cb_arg, int bserrno) {
    SPDK_NOTICELOG("The partition manager has been closed, return code is %d\n", bserrno);
    on_osd_stop();
}

static void rpc_server_stoped([[maybe_unused]] void *cb_arg, int bserrno) {
    SPDK_NOTICELOG("The rpc servers have been stop, return code is %d\n", bserrno);
    cur_stop_state = stop_state::blobstore;
    on_osd_stop();
}

static void osd_stop(void *arg) noexcept {
    SPDK_NOTICELOG("Stop the osd service, thread id %lu\n", utils::get_spdk_thread_id());
    switch (cur_stop_state) {
    case stop_state::data_statistics: {
        cur_stop_state = stop_state::monitor_client;
        if(g_data_statistics){
            SPDK_NOTICELOG("Stopping the data statistics\n");
            g_data_statistics->stop(on_osd_stop);
            return;
        }
        [[fallthrough]];
    }
    case stop_state::monitor_client: {
        cur_stop_state = stop_state::pg_manager;
        if (g_monitor_client) {
            SPDK_NOTICELOG("Stopping the monitor client\n");
            g_monitor_client->stop(on_osd_stop);
            return;
        }
        [[fallthrough]];
    }
    case stop_state::pg_manager: {
        cur_stop_state = stop_state::connection_cache;
        if (global_pm) {
            SPDK_NOTICELOG("Stopping the partition manager\n");
            global_pm->stop(on_pm_closed, nullptr);
            return;
        }
        [[fallthrough]];
    }
    case stop_state::connection_cache: {
        cur_stop_state = stop_state::rpc_server;
        if (global_conn_cache) {
            SPDK_NOTICELOG("Stopping the connection cache\n");
            global_conn_cache->stop(on_osd_stop);
            return;
        }
        [[fallthrough]];
    }
    case stop_state::rpc_server: {
        if (osd_server.rpc_servers.empty() && osd_server.tcp_rpc_servers.empty()) {
            cur_stop_state = stop_state::blobstore;
        } else {
            auto shard_num = core_sharded::system::capacity();
            if(shard_num > 0){
                utils::multi_complete *complete = new utils::multi_complete(shard_num, shard_num, rpc_server_stoped, nullptr);
                for (uint32_t shard_id = 0; shard_id < shard_num; shard_id++) {
                    core_sharded::get_core_sharded().invoke_on(
                      shard_id,
                      [shard_id, complete](){
                        SPDK_NOTICELOG("Stopping rpc server, shard id %u\n", shard_id);
                        spdk_poller_unregister(&osd_server.metrics_pollers.at(shard_id));
                        if (osd_server.transport_mode == "tcp") {
                            auto& rpc_srv = osd_server.tcp_rpc_servers.at(shard_id);
                            rpc_srv->stop([complete](){
                                complete->complete(err::E_SUCCESS);
                            });
                        } else {
                            auto& rpc_srv = osd_server.rpc_servers.at(shard_id);
                            rpc_srv->stop([complete](){
                                complete->complete(err::E_SUCCESS);
                            });
                        }
                      }
                    );
                }
                return;
            }
        }

        [[fallthrough]];
    }
    case stop_state::blobstore: {
        SPDK_NOTICELOG("Stopping the blobstore\n");
        if (global_osd_service) {
            global_osd_service->stop();
        }
        observability::set_global(nullptr);
        observability::set_spdk_bdev_name(nullptr);
        observability::tracing::shutdown();
        osd_server.metrics.reset();
        ::storage_fini(on_blob_closed, nullptr);
        return;
    }
    default:
        return;
    }
}

static void on_osd_stop() noexcept {
    auto app_thread = spdk_thread_get_app_thread();
    auto cur_thread = spdk_get_thread();
    osd_server.server_control_counter = 0;
    if(cur_thread == app_thread){
        osd_stop(nullptr);
    } else {
        spdk_thread_send_msg(app_thread, osd_stop, nullptr);
    }
}

static bool check_disk_addr_valid(std::string type, std::string addr){
    if(type == "aio" || type == "uring"){
         std::regex pattern("^/.+");
         if(!std::regex_match(addr, pattern)){
             std::cerr << "disk path: " << addr << " is not absolute path" << std::endl;
             return false;
         }
         struct stat fstat;
         if(stat(addr.c_str(), &fstat) != 0){
             std::cerr << "disk path: " << addr << " is not exist" << std::endl;
             return false;
         }
         if(!S_ISBLK(fstat.st_mode) && !S_ISREG(fstat.st_mode)){
             std::cerr << "disk path: " << addr << " is not a block device or file" << std::endl;
             return false;
         }
    }else{
        std::regex pattern("^[a-z0-9]{4}:[a-z0-9]{2}:[a-z0-9]{2}\\.[a-z0-9]{1}$");
        if(!std::regex_match(addr, pattern)){
             std::cerr << "disk BDF " << addr << " is invalid" << std::endl;
             return false;
        }
    }
    return true;
}

inline std::string core_size_path() {
    std::string file_name = g_local_state_path + "/core_size";
    return file_name;
}

inline std::string rpc_port_path(uint32_t shard_id) {
    return g_local_state_path + "/rpc_port_" + std::to_string(shard_id);
}

int save_core_size(int core_num) {
    std::string  core_size = std::to_string(core_num);
    std::string path = core_size_path();
    std::ofstream ofs(path, std::ios_base::trunc);
    if(!ofs.is_open()){
        std::cerr << "save core maks to file " << path << "failed." << std::endl;
        return -1;
    }
    ofs << core_size << std::endl;
    ofs.close();
    return 0;
}
std::optional<int> get_core_size(){
    std::string path = core_size_path();
    if(!std::filesystem::exists(path)){
        std::cerr << "get core maks from file " << path << "failed: File does not exist" << std::endl;
        return std::nullopt;
    }
    std::ifstream ifs(path);

    if(!ifs.is_open()){
        std::cerr << "get core maks from file " << path << "failed: File can not be opened." << std::endl;
        return std::nullopt;
    }

    std::string data;
    if(!getline(ifs, data)){
        ifs.close();
        return std::nullopt;
    }

    ifs.close();
    int core_size;
    try {
        // On first boot, core_mask in OSD config stores the core count bound during mkfs
        core_size = std::stoi(data);
    } catch (const std::invalid_argument& ) {
        std::cerr << "date in file core_size is invalid" << std::endl;
        return std::nullopt;
    } catch (const std::out_of_range& ) {
        std::cerr << "date in file core_size is invalid" << std::endl;
        return std::nullopt;
    }
    return core_size;
}

int save_rpc_port(uint32_t shard_id, uint32_t port) {
    std::ofstream ofs(rpc_port_path(shard_id), std::ios_base::trunc);
    if(!ofs.is_open()){
        std::cerr << "save rpc port file failed for shard " << shard_id << std::endl;
        return -1;
    }
    ofs << port << std::endl;
    return 0;
}

std::optional<uint32_t> get_rpc_port(uint32_t shard_id) {
    std::ifstream ifs(rpc_port_path(shard_id));
    std::string data;
    int port;

    if(!ifs.is_open() || !getline(ifs, data)){
        return std::nullopt;
    }
    try {
        port = std::stoi(data);
    } catch (const std::exception&) {
        return std::nullopt;
    }
    if(port <= 0 || port > 65535){
        return std::nullopt;
    }
    return static_cast<uint32_t>(port);
}

int
run_chunkserver(int argc, char *argv[])
{
	struct spdk_app_opts opts = {};
	int rc;

	spdk_app_opts_init(&opts, sizeof(opts));
	opts.name = "block";
    opts.iova_mode = "va";

	// disable tracing because it's memory consuming
	opts.num_entries = 0;
    opts.shutdown_cb = on_osd_stop;
	opts.print_level = ::spdk_log_level::SPDK_LOG_DEBUG;

	if ((rc = spdk_app_parse_args(argc, argv, &opts, "C:I:U:fFS:N:", g_cmdline_opts,
				      osd_parse_arg, osd_usage)) !=
	    SPDK_APP_PARSE_ARGS_SUCCESS) {
		exit(rc);
	}

    if (g_mkfs) {
        auto core_count = std::min(get_nprocs(), utils::MAX_CPU_CORES);
        if(g_core_num <= 0 || g_core_num > core_count){
            std::cerr << "--core-num <num> must be in (0, " << core_count << "]" << std::endl;
            return -EINVAL;
        }
    }

    if(utils::g_numa_node >= 0){
        int max_node = utils::get_numa_node();
        if(utils::g_numa_node > max_node){
            std::cerr << "invalid --numa-node " << utils::g_numa_node << ": valid range [0, " << max_node << "]" << std::endl;
            return -EINVAL;
        }
    }

    std::string config_error;
    if (!chunkserver::config::load_json(g_json_conf, osd_server.pt, config_error)) {
        std::cerr << "ERROR: Parse json configuration file error, reason is " << config_error << std::endl;
        osd_usage();
        return -EINVAL;
    }

    if (!chunkserver::log::configure(osd_server.pt, opts, config_error)) {
        std::cerr << "ERROR: Invalid ChunkServer logging configuration, reason is "
                  << config_error << std::endl;
        return -EINVAL;
    }

    if (osd_server.pt.count(k_osd_data_dir_key) > 0) {
        g_conf_path = osd_server.pt.get<std::string>(k_osd_data_dir_key);
    }

    // Local identity and runtime state must live in a stable directory that
    // does not depend on the logical OSD ID. The ID is assigned by Monitor
    // only after the blobstore UUID has been loaded and registered.
    if (osd_server.pt.count(k_osd_local_dir_key) > 0) {
        g_local_state_path = osd_server.pt.get<std::string>(k_osd_local_dir_key);
    } else if (g_id >= 0) {
        // Keep old deployments startable when they still provide --id and do
        // not yet have the new osd_local_dir setting.
        g_local_state_path = g_conf_path + "/osd-" + std::to_string(g_id);
    } else {
        g_local_state_path = g_conf_path + "/osd";
    }
    std::error_code local_dir_error;
    std::filesystem::create_directories(g_local_state_path, local_dir_error);
    if (local_dir_error) {
        std::cerr << "Can not create OSD local state directory "
                  << g_local_state_path << ": " << local_dir_error.message() << std::endl;
        return -EINVAL;
    }
    osd_server.osd_local_dir = g_local_state_path;

    if (osd_server.pt.count(k_osd_no_huge_key) > 0) {
        opts.no_huge = osd_server.pt.get<bool>(k_osd_no_huge_key);
    }

    if (osd_server.pt.count(k_osd_mem_size_mb_key) > 0) {
        opts.mem_size = osd_server.pt.get<int>(k_osd_mem_size_mb_key);
    } else if (opts.no_huge) {
        opts.mem_size = 1024;
    }

    if (opts.no_huge || osd_server.pt.count(k_osd_iobuf_small_pool_count_key) > 0 ||
        osd_server.pt.count(k_osd_iobuf_large_pool_count_key) > 0) {
        spdk_iobuf_opts iobuf_opts = {};
        spdk_iobuf_get_opts(&iobuf_opts, sizeof(iobuf_opts));
        iobuf_opts.opts_size = sizeof(iobuf_opts);
        if (opts.no_huge) {
            // Cover the Docker profile's one/two-reactor channel caches.
            // Larger deployments must size these using SPDK iobuf statistics;
            // explicit settings below remain authoritative.
            iobuf_opts.small_pool_count = 2048;
            iobuf_opts.large_pool_count = 256;
        }
        if (osd_server.pt.count(k_osd_iobuf_small_pool_count_key) > 0) {
            iobuf_opts.small_pool_count = osd_server.pt.get<uint64_t>(k_osd_iobuf_small_pool_count_key);
        }
        if (osd_server.pt.count(k_osd_iobuf_large_pool_count_key) > 0) {
            iobuf_opts.large_pool_count = osd_server.pt.get<uint64_t>(k_osd_iobuf_large_pool_count_key);
        }
        if (spdk_iobuf_set_opts(&iobuf_opts) != 0) {
            std::cerr << "failed to configure spdk iobuf options" << std::endl;
            return -EINVAL;
        }
    }

    auto disk_addr_file = get_bdev_disk_addr_file();
    auto disk_addr = get_file_data(disk_addr_file);
    if(!disk_addr){
        std::cerr << "Can not get disk addr from file " << disk_addr_file << std::endl;
        return -EINVAL;
    }

    auto bdev_type_file = get_bdev_type_file();
    auto persisted_bdev_type = get_file_data(bdev_type_file);
    auto configured_bdev_type = osd_server.pt.get_optional<std::string>(k_bdev_type_key);

    if (configured_bdev_type) {
        g_bdev_type = configured_bdev_type.value();
    } else if (persisted_bdev_type) {
        // Keep existing OSDs startable while making the JSON value the
        // preferred source of truth for new deployments.
        g_bdev_type = persisted_bdev_type.value();
    } else if (g_mkfs) {
        g_bdev_type = "uring";
    } else {
        std::cerr << "bdev_type must be set in the OSD config or persisted in "
                  << bdev_type_file << std::endl;
        return -EINVAL;
    }

    if (!is_supported_bdev_type(g_bdev_type)) {
        std::cerr << "bdev_type must be 'aio', 'uring' or 'nvme'" << std::endl;
        return -EINVAL;
    }

    if (persisted_bdev_type && persisted_bdev_type.value() != g_bdev_type) {
        if (!g_mkfs || !g_force) {
            std::cerr << "configured bdev_type '" << g_bdev_type
                      << "' does not match initialized bdev_type '"
                      << persisted_bdev_type.value() << "'. Reformat with --mkfs --force "
                         "before changing the OSD backend."
                      << std::endl;
            return -EINVAL;
        }
    }

    if (g_mkfs && (!persisted_bdev_type || persisted_bdev_type.value() != g_bdev_type) &&
        !save_file_data(bdev_type_file, g_bdev_type)) {
        std::cerr << "Can not persist bdev type to file " << bdev_type_file << std::endl;
        return -EINVAL;
    }

    if(!check_disk_addr_valid(g_bdev_type, disk_addr.value())){
        return -EINVAL;
    }

    std::string bdev_json_file = get_bdev_json_file_name();

    osd_server.bdev_addr = disk_addr.value();

    static int min_raft_time_msec = 500;
    static int max_raft_time_msec = 30000;
    if(osd_server.pt.count("raft_heartbeat_period_time_msec") > 0){
        int value = osd_server.pt.get_child("raft_heartbeat_period_time_msec").get_value<int>();
        if(value < min_raft_time_msec || value > max_raft_time_msec){
            std::cerr << "raft_heartbeat_period_time_msec must be in [" <<
              min_raft_time_msec << "," <<  max_raft_time_msec << "], which is measured in milliseconds" << std::endl;
            return -EINVAL;
        }
        osd_server.raft_heartbeat_period_time_msec = value;
    }
    if(osd_server.pt.count("raft_lease_time_msec") > 0){
        int value = osd_server.pt.get_child("raft_lease_time_msec").get_value<int>();
        if(value < min_raft_time_msec || value > max_raft_time_msec){
            std::cerr << "raft_lease_time_msec must be in [" <<
              min_raft_time_msec << "," <<  max_raft_time_msec << "], which is measured in milliseconds" << std::endl;
            return -EINVAL;
        }
        osd_server.raft_lease_time_msec = value;
    }
    if(osd_server.pt.count("raft_election_timeout_msec") > 0){
        int value = osd_server.pt.get_child("raft_election_timeout_msec").get_value<int>();
        if(value < min_raft_time_msec || value > max_raft_time_msec){
            std::cerr << "raft_election_timeout_msec must be in [" <<
              min_raft_time_msec << "," <<  max_raft_time_msec << "], which is measured in milliseconds" << std::endl;
            return -EINVAL;
        }
        osd_server.raft_election_timeout_msec = value;
    }

    if(from_configuration(&osd_server) != 0){
        return -EINVAL;
    }

    std::string pid_path = get_pid_path();
    save_pid(pid_path.c_str());

    std::string reactor_mask;
    if (g_mkfs) {
        auto core_mask = utils::get_core_mask(g_core_num);
        if(!core_mask){
            return -EINVAL;
        }

        // Read saved CPU core count from mkfs and allocate CPU cores on OSD startup
        if(save_core_size(g_core_num) != 0){
            return -EINVAL;
        }
        reactor_mask = core_mask.value();
    } else {
        auto opt = get_core_size();
        if(!opt) {
            return -EINVAL;
        }

        int core_size = opt.value();
        auto core_mask = utils::get_core_mask(core_size);
        if(!core_mask){
            return -EINVAL;
        }
        reactor_mask = core_mask.value();
        get_bs_disk_space(core_size);
    }

    opts.reactor_mask = reactor_mask.c_str();

    remove_bdev_json_file();
    save_bdev_json(bdev_json_file, osd_server);

    opts.json_config_file = bdev_json_file.c_str();

    // The Monitor-assigned ID is not available until after the UUID
    // registration completes. Keep the SPDK management socket in the stable
    // local OSD directory so multiple first-boot OSD processes cannot collide
    // on the temporary -1 ID.
    std::string sock_path = g_local_state_path + "/osd.sock";
    opts.rpc_addr = sock_path.c_str();
	/* Blocks until the application is exiting */
	rc = spdk_app_start(&opts, on_app_started, &osd_server);
    if(rc == err::E_INVAL){
        std::cerr << "the disk " << osd_server.bdev_addr << " is probably invalid" << std::endl;
    }

    if(rc != 0)
        remove_bdev_json_file();

	spdk_app_fini();
	buffer_pool_fini();
    utils::unclaim_cores();

	return rc;
}
