/* Copyright (c) 2026 OmniStorage contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#include "osd.h"
#include "runtime/config/config.h"
#include "localstore/device_config.h"
#include "runtime/get_core.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <set>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <numa.h>
#include <poll.h>
#include <sched.h>
#include <spawn.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

extern char** environ;

namespace {
namespace fs = std::filesystem;
using chunkserver::config::load_json;
using chunkserver::config::read_state;
using clock_type = std::chrono::steady_clock;

constexpr int worker_ready_fd = 3;
constexpr auto worker_env = "OMNISTORE_LAUNCH_FD";
volatile std::sig_atomic_t interrupted{};

class fd {
public:
    explicit fd(int value = -1) : _value(value) {}
    ~fd() { reset(); }
    fd(fd&& other) noexcept : _value(std::exchange(other._value, -1)) {}
    fd(const fd&) = delete;
    int get() const { return _value; }
    void reset() {
        if (_value >= 0) ::close(std::exchange(_value, -1));
    }
private:
    int _value;
};

struct placement {
    fs::path config;
    fs::path directory;
    std::string cores;
    int numa{};
};

struct worker {
    pid_t pid;
    fd ready;
};

struct conf_arg {
    std::string path;
    int args{};
};

conf_arg config_argument(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
        std::string_view value(argv[i]);
        if ((value == "-C" || value == "--conf") && i + 1 < argc) return {argv[i + 1], 2};
        if (value.starts_with("--conf=")) return {std::string(value.substr(7)), 1};
        if (value.starts_with("-C") && value.size() > 2) return {std::string(value.substr(2)), 1};
    }
    return {};
}

std::vector<placement> read_placements(const fs::path& node, const boost::property_tree::ptree& osds) {
    if (!osds.data().empty() || osds.empty()) throw std::invalid_argument("local_osds must be a nonempty array");
    cpu_set_t affinity;
    if (::sched_getaffinity(0, sizeof(affinity), &affinity) != 0) {
        throw std::system_error(errno, std::generic_category(), "read CPU affinity");
    }

    std::set<int> cpus;
    std::set<fs::path> directories;
    std::set<std::string> devices;
    std::set<int> ports;
    std::optional<std::string> host;
    char hostname[256]{};
    if (::gethostname(hostname, sizeof(hostname) - 1) != 0) {
        throw std::system_error(errno, std::generic_category(), "read node hostname");
    }
    std::vector<placement> placements;
    for (const auto& [key, item] : osds) {
        if (!key.empty()) throw std::invalid_argument("local_osds must be an array");
        auto path = fs::canonical(node.parent_path() / item.get<std::string>("config"));
        boost::property_tree::ptree config;
        std::string error;
        if (!load_json(path.string(), config, error)) throw std::invalid_argument(path.string() + ": " + error);
        if (config.count("local_osds")) throw std::invalid_argument("an OSD config cannot contain local_osds");

        auto name = config.get<std::string>("osd_host", "");
        if (name.empty()) name = hostname;
        if (host && *host != name) throw std::invalid_argument("all local OSDs must use the same host failure domain");
        host = std::move(name);

        fs::path directory = config.get<std::string>("osd_local_dir");
        if (!directory.is_absolute()) throw std::invalid_argument("osd_local_dir must be absolute: " + path.string());
        directory = fs::canonical(directory);
        if (!directories.insert(directory).second) throw std::invalid_argument("duplicate OSD directory: " + directory.string());

        localstore::device_config device;
        if (!device.load(config, directory.string(), -1, false, false)) {
            throw std::invalid_argument("invalid device for " + directory.string());
        }
        const auto identity = localstore::device_identity(device.backend, device.address);
        if (!identity || !devices.insert(*identity).second) {
            throw std::invalid_argument("duplicate or invalid OSD device: " + device.address);
        }
        if (device.backend == "nvme" &&
            read_state("/sys/bus/pci/devices/" + device.address + "/class") != std::optional<std::string>("0x010802")) {
            throw std::invalid_argument("NVMe PCI controller does not exist: " + device.address);
        }

        const auto count = read_state((directory / "core_size").string());
        if (!count) throw std::invalid_argument("OSD must be explicitly formatted first: " + directory.string());
        int shards = std::stoi(*count);
        const auto& cores = item.get_child("cpus");
        if (shards <= 0 || cores.size() != static_cast<size_t>(shards) ||
            !device.load_layout(shards)) {
            throw std::invalid_argument("CPU allocation must match the persisted Shard layout: " + directory.string());
        }
        if (config.get<int>("osd_mem_size_mb", 0) <= 0) {
            throw std::invalid_argument("osd_mem_size_mb must be set for " + directory.string());
        }
        const auto numa = item.get<int>("numa_node", -1);
        if (numa < -1 || (numa >= 0 && (::numa_available() < 0 || numa > ::numa_max_node()))) {
            throw std::invalid_argument("invalid NUMA node for " + directory.string());
        }

        std::vector<int> assigned;
        for (const auto& [cpu_key, value] : cores) {
            const auto core = value.get_value<int>();
            if (!cpu_key.empty() || core < 0 || core >= utils::MAX_CPU_CORES || !CPU_ISSET(core, &affinity) ||
                (numa >= 0 && ::numa_node_of_cpu(core) != numa) || !cpus.insert(core).second) {
                throw std::invalid_argument("unavailable, repeated or out-of-NUMA CPU " + std::to_string(core));
            }
            assigned.push_back(core);
        }
        std::sort(assigned.begin(), assigned.end());
        std::string selected;
        for (const auto core : assigned) {
            if (!selected.empty()) selected += ',';
            selected += std::to_string(core);
        }

        const auto metrics = config.get<uint16_t>("metrics_port", 0);
        if (metrics && !ports.insert(metrics).second) throw std::invalid_argument("duplicate Metrics port");
        for (int shard = 0; shard < shards; ++shard) {
            const auto saved = read_state((directory / ("rpc_port_" + std::to_string(shard))).string());
            if (!saved) continue;
            const auto port = std::stoi(*saved);
            if (port > 0 && port <= UINT16_MAX && !ports.insert(port).second) {
                throw std::invalid_argument("duplicate saved RPC or Metrics port " + std::to_string(port));
            }
        }
        placements.push_back({std::move(path), std::move(directory), std::move(selected), numa});
    }
    return placements;
}

void check(int error, const char* name) {
    if (error) throw std::system_error(error, std::generic_category(), name);
}

worker spawn(const placement& osd) {
    int channel[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, channel) != 0) {
        check(errno, "create readiness socket");
    }
    fd parent(channel[0]), child(channel[1]);
    fd ready(::fcntl(child.get(), F_DUPFD_CLOEXEC, worker_ready_fd + 1));
    if (ready.get() < 0) check(errno, "reserve readiness socket");
    fd input(::open("/dev/null", O_RDONLY | O_CLOEXEC));
    fd output(::open((osd.directory / "launcher.log").c_str(),
                     O_WRONLY | O_APPEND | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0640));
    if (input.get() < 0 || output.get() < 0) check(errno, "open OSD input/log");

    std::vector<std::string> env;
    for (auto** value = environ; *value; ++value) {
        const std::string_view entry(*value);
        if (!entry.starts_with("OMNISTORE_NODE_CORES=") && !entry.starts_with("OMNISTORE_LAUNCH_FD=")) {
            env.emplace_back(entry);
        }
    }
    env.push_back("OMNISTORE_NODE_CORES=" + osd.cores);
    env.push_back(std::string(worker_env) + '=' + std::to_string(worker_ready_fd));
    std::vector<char*> envp;
    for (auto& value : env) envp.push_back(value.data());
    envp.push_back(nullptr);

    std::vector<std::string> args{"chunkserver", "-C", osd.config.string(), "-N", std::to_string(osd.numa)};
    std::vector<char*> argv;
    for (auto& arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);

    posix_spawn_file_actions_t actions;
    check(::posix_spawn_file_actions_init(&actions), "initialize OSD file actions");
    struct action_cleanup {
        posix_spawn_file_actions_t& actions;
        ~action_cleanup() { ::posix_spawn_file_actions_destroy(&actions); }
    } actions_guard{actions};
    check(::posix_spawn_file_actions_adddup2(&actions, input.get(), STDIN_FILENO), "redirect OSD stdin");
    check(::posix_spawn_file_actions_adddup2(&actions, output.get(), STDOUT_FILENO), "redirect OSD stdout");
    check(::posix_spawn_file_actions_adddup2(&actions, output.get(), STDERR_FILENO), "redirect OSD stderr");
    check(::posix_spawn_file_actions_adddup2(&actions, ready.get(), worker_ready_fd), "pass readiness socket");
    check(::posix_spawn_file_actions_addclosefrom_np(&actions, worker_ready_fd + 1), "close inherited descriptors");

    posix_spawnattr_t attrs;
    check(::posix_spawnattr_init(&attrs), "initialize OSD spawn attributes");
    struct attr_cleanup {
        posix_spawnattr_t& attrs;
        ~attr_cleanup() { ::posix_spawnattr_destroy(&attrs); }
    } attrs_guard{attrs};
    check(::posix_spawnattr_setflags(&attrs, POSIX_SPAWN_SETSID), "detach OSD session");

    pid_t pid{};
    check(::posix_spawn(&pid, "/proc/self/exe", &actions, &attrs, argv.data(), envp.data()), "exec OSD");
    return {pid, std::move(parent)};
}

bool exited(worker& child) {
    int status{};
    if (const auto rc = ::waitpid(child.pid, &status, WNOHANG);
        rc == child.pid || (rc < 0 && errno == ECHILD)) {
        child.pid = -1;
        return true;
    }
    return false;
}

void rollback(std::vector<worker>& workers) {
    for (auto& child : workers) {
        child.ready.reset();
        if (child.pid > 0) ::kill(child.pid, SIGTERM);
    }
    const auto deadline = clock_type::now() + std::chrono::seconds(15);
    for (;;) {
        bool any{};
        for (auto& child : workers) {
            if (child.pid > 0 && !exited(child)) any = true;
        }
        if (!any) return;
        if (clock_type::now() >= deadline) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    for (auto& child : workers) {
        if (child.pid < 0) continue;
        ::kill(child.pid, SIGKILL);
        while (::waitpid(child.pid, nullptr, 0) < 0 && errno == EINTR) {}
    }
}

int launch(const std::vector<placement>& placements, std::chrono::seconds timeout) {
    std::vector<worker> workers;
    workers.reserve(placements.size());
    const auto deadline = clock_type::now() + timeout;
    std::signal(SIGINT, [](int) { interrupted = 1; });
    std::signal(SIGTERM, [](int) { interrupted = 1; });
    try {
        for (const auto& osd : placements) {
            if (interrupted) throw std::runtime_error("startup interrupted");
            workers.push_back(spawn(osd));
        }
        size_t ready_count{};
        std::vector<pollfd> sockets(workers.size());
        while (ready_count < workers.size()) {
            if (interrupted || clock_type::now() >= deadline) {
                throw std::runtime_error(interrupted ? "startup interrupted" : "OSD readiness timed out");
            }
            for (size_t i = 0; i < workers.size(); ++i) sockets[i] = {workers[i].ready.get(), POLLIN, 0};
            const auto rc = ::poll(sockets.data(), sockets.size(), 100);
            if (rc < 0 && errno != EINTR) check(errno, "wait for OSD readiness");

            for (size_t i = 0; i < workers.size(); ++i) {
                auto& child = workers[i];
                if (sockets[i].revents) {
                    char reply{};
                    if (::recv(child.ready.get(), &reply, sizeof(reply), MSG_DONTWAIT) != 1 || reply != 'R') {
                        throw std::runtime_error("OSD startup failed: " + placements[i].directory.string());
                    }
                    child.ready.reset();
                    ++ready_count;
                }
                if (exited(child)) throw std::runtime_error("OSD exited during startup: " + placements[i].directory.string());
            }
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << "; stopping OSDs started by this invocation\n";
        rollback(workers);
        return EXIT_FAILURE;
    }
    if (interrupted) {
        rollback(workers);
        return EXIT_FAILURE;
    }
    for (size_t i = 0; i < workers.size(); ++i) {
        std::cout << "OSD ready, PID " << workers[i].pid << ", state " << placements[i].directory << '\n';
    }
    return EXIT_SUCCESS;
}
} // namespace

int main(int argc, char* argv[]) {
    if (const char* ready = std::getenv(worker_env);
        ready && std::string_view(ready) == "3" && ::fcntl(worker_ready_fd, F_GETFD) >= 0) {
        ::fcntl(worker_ready_fd, F_SETFD, FD_CLOEXEC);
        ::unsetenv(worker_env);
        return run_osd(argc, argv, worker_ready_fd);
    }
    const auto conf = config_argument(argc, argv);
    boost::property_tree::ptree settings;
    std::string error;
    if (conf.path.empty() || !load_json(conf.path, settings, error) || !settings.count("local_osds")) {
        // Keep existing one-OSD services, including containers, in the foreground.
        return run_osd(argc, argv);
    }
    try {
        if (argc != conf.args + 1) throw std::invalid_argument("node configuration accepts only --conf; format each OSD explicitly");
        if (::getpid() == 1 || (::getppid() == 1 &&
            (fs::exists("/.dockerenv") || fs::exists("/run/.containerenv")))) {
            throw std::invalid_argument("node launcher cannot own container lifetime; use a foreground OSD per container");
        }
        const auto node = fs::canonical(conf.path);
        fd lock(::open(node.c_str(), O_RDONLY | O_CLOEXEC));
        if (lock.get() < 0 || ::flock(lock.get(), LOCK_EX | LOCK_NB) != 0) {
            throw std::runtime_error("node configuration already launching or cannot be locked");
        }
        const auto timeout = settings.get<int>("startup_timeout_sec", 120);
        if (timeout < 1 || timeout > 3600) throw std::invalid_argument("startup_timeout_sec must be between 1 and 3600");
        return launch(read_placements(node, settings.get_child("local_osds")), std::chrono::seconds(timeout));
    } catch (const std::exception& exception) {
        std::cerr << "ChunkServer launch: " << exception.what() << '\n';
        return EXIT_FAILURE;
    }
}
