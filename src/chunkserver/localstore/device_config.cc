// SPDX-License-Identifier: MulanPSL-2.0
#include "localstore/device_config.h"

#include "localstore/core/blob_manager.h"
#include "runtime/config/config.h"

#include <boost/property_tree/ptree.hpp>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <regex>
#include <sstream>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/file.h>
#include <fcntl.h>
#include <unistd.h>
#include <filesystem>
#include <algorithm>
#include <cctype>

namespace localstore {
namespace {
bool valid_disk_address(const std::string& backend, const std::string& address) {
    if (backend == "nvme") {
        static const std::regex bdf(R"(^[a-z0-9]{4}:[a-z0-9]{2}:[a-z0-9]{2}\.[a-z0-9]$)");
        return std::regex_match(address, bdf);
    }
    struct stat st{};
    return address.size() > 1 && address.front() == '/' && ::stat(address.c_str(), &st) == 0 &&
           (S_ISBLK(st.st_mode) || S_ISREG(st.st_mode));
}
}

std::optional<std::string> device_identity(const std::string& backend, const std::string& address) {
    if (!valid_disk_address(backend, address)) return std::nullopt;
    if (backend == "nvme") {
        auto bdf = address;
        std::transform(bdf.begin(), bdf.end(), bdf.begin(), [](unsigned char ch) { return std::tolower(ch); });
        return "pci-" + bdf;
    }
    struct stat st{};
    if (::stat(address.c_str(), &st) != 0) return std::nullopt;
    if (S_ISBLK(st.st_mode)) {
        const auto number = std::to_string(major(st.st_rdev)) + ":" + std::to_string(minor(st.st_rdev));
        std::error_code error;
        const auto path = std::filesystem::canonical("/sys/dev/block/" + number, error);
        if (!error) {
            // An NVMe namespace or partition aliases the same controller as PCI attach.
            bool nvme_namespace = false;
            for (auto part = path; part != part.root_path(); part = part.parent_path()) {
                const auto name = part.filename().string();
                nvme_namespace |= name.starts_with("nvme");
                if (nvme_namespace && valid_disk_address("nvme", name)) return "pci-" + name;
            }
            if (std::filesystem::exists(path / "partition", error)) {
                if (auto parent = chunkserver::config::read_state((path.parent_path() / "dev").string())) {
                    return "block-" + *parent;
                }
            }
        }
        return "block-" + number;
    }
    return "file-" + std::to_string(st.st_dev) + "-" + std::to_string(st.st_ino);
}

int lock_device(const std::string& identity) {
    const auto path = "/var/tmp/omnistore-device-" + identity + ".lock";
    const auto fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) return -1;
    if (::flock(fd, LOCK_EX | LOCK_NB) == 0) return fd;
    ::close(fd);
    return -1;
}

bool device_config::load(const boost::property_tree::ptree& pt, const std::string& dir,
                         int id, bool mkfs, bool force) {
    using chunkserver::config::read_state;
    path = dir + "/disk";
    _backend_file = dir + "/bdev_type";
    auto disk_addr = read_state(path);
    if(!disk_addr){
        std::cerr << "Can not get disk addr from file " << path << std::endl;
        return false;
    }

    auto persisted_bdev_type = read_state(_backend_file);
    auto configured_bdev_type = pt.get_optional<std::string>("bdev_type");

    if (configured_bdev_type) {
        backend = configured_bdev_type.value();
    } else if (persisted_bdev_type) {
        // Keep existing OSDs startable while making the JSON value the
        // preferred source of truth for new deployments.
        backend = persisted_bdev_type.value();
    } else if (mkfs) {
        backend = "uring";
    } else {
        std::cerr << "bdev_type must be set in the OSD config or persisted in "
                  << _backend_file << std::endl;
        return false;
    }

    if (backend != "uring" && backend != "nvme") {
        std::cerr << "bdev_type must be 'uring' or 'nvme'; AIO is not supported" << std::endl;
        return false;
    }

    if (persisted_bdev_type && persisted_bdev_type.value() != backend) {
        if (!mkfs || !force) {
            std::cerr << "configured bdev_type '" << backend
                      << "' does not match initialized bdev_type '"
                      << persisted_bdev_type.value() << "'. Reformat with --mkfs --force "
                         "before changing the OSD backend."
                      << std::endl;
            return false;
        }
    }

    if (!valid_disk_address(backend, *disk_addr)) {
        std::cerr << "Invalid " << backend << " device address: " << *disk_addr << '\n';
        return false;
    }

    cache_mb = pt.get<uint32_t>("bdev_cache_mb", 0);
    if (cache_mb && (cache_mb < 64 || cache_mb > 4096)) {
        std::cerr << "bdev_cache_mb must be 0 (disabled) or 64..4096 MiB" << std::endl;
        return false;
    }
#ifndef OMNISTORE_ENABLE_OCF
    if (cache_mb) {
        std::cerr << "bdev_cache_mb requires OMNISTORE_ENABLE_OCF" << std::endl;
        return false;
    }
#endif
    address = *disk_addr;
    name = backend + std::to_string(id >= 0 ? id : 0);
    return true;
}

std::string device_config::bdev_name() const {
    return name + (backend == "nvme" ? "n1" : "") + (cache_mb ? "-cached" : "");
}

bool device_config::write_spdk_config(const std::string& file) const {
    std::ofstream out(file);
    out << R"({"subsystems":[{"subsystem":"bdev","config":[{"method":)";
    if (backend == "nvme") {
        out << R"("bdev_nvme_attach_controller","params":{"trtype":"pcie","traddr":)"
            << std::quoted(address);
    } else {
        out << std::quoted("bdev_" + backend + "_create")
            << R"(,"params":{"block_size":512,"filename":)" << std::quoted(address);
    }
    out << R"(,"name":)" << std::quoted(name) << "}}";
    if (cache_mb) {
        const auto core = name + (backend == "nvme" ? "n1" : "");
        out << R"(,{"method":"bdev_malloc_create","params":{"name":)"
            << std::quoted(core + "-cache-memory") << R"(,"block_size":512,"num_blocks":)"
            << uint64_t(cache_mb) * 2048 << "}}"
            << R"(,{"method":"bdev_ocf_create","params":{"name":)" << std::quoted(core + "-cached")
            << R"(,"mode":"wt","cache_line_size":64,"cache_bdev_name":)"
            << std::quoted(core + "-cache-memory") << R"(,"core_bdev_name":)"
            << std::quoted(core) << "}}";
    }
    out << "]}]}";
    out.close();
    return bool(out);
}

bool device_config::save_layout() const {
    std::ofstream out(path);
    out << address << '\n';
    for (const auto& [start, length] : g_bs_space) {
        out << start << ' ' << length << '\n';
    }
    out.close();
    return bool(out) && chunkserver::config::write_state(_backend_file, backend);
}

bool device_config::load_layout(uint32_t shards) const {
    std::ifstream in(path);
    std::string line;
    std::getline(in, line); // The first line remains the device address.
    g_bs_space.clear();
    for (uint32_t shard = 0; shard < shards; ++shard) {
        uint64_t start{}, length{};
        if (!std::getline(in, line) || !(std::istringstream(line) >> start >> length)) {
            return false;
        }
        g_bs_space.emplace_back(start, length);
    }
    return true;
}
}
