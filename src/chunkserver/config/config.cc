/* Copyright (c) 2026 OmniStore contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#include "config/config.h"

#include <boost/property_tree/json_parser.hpp>

#include <exception>

namespace chunkserver::config {

bool load_json(const std::string& path,
               boost::property_tree::ptree& tree,
               std::string& error) {
    try {
        boost::property_tree::read_json(path, tree);
        return true;
    } catch (const std::exception& exception) {
        error = exception.what();
        return false;
    }
}

}  // namespace chunkserver::config

#include "runtime/get_core.h"
#include "runtime/utils.h"

#include <spdk/event.h>
#include <spdk/thread.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <fcntl.h>
#include <sys/sysinfo.h>
#include <unistd.h>

namespace chunkserver::config {
namespace {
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
}

std::optional<std::string> read_state(const std::string& path) {
    std::ifstream file(path);
    std::string line;
    if (!std::getline(file, line)) return std::nullopt;
    return line;
}

bool write_state(const std::string& path, const std::string& data) {
    std::ofstream file(path);
    file << data << '\n';
    file.close();
    return bool(file);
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
}
