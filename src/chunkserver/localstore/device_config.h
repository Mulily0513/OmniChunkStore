// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <boost/property_tree/ptree_fwd.hpp>
#include <cstdint>
#include <string>
#include <optional>

namespace localstore {
// The identity follows symlinks and identifies block aliases by their device number.
std::optional<std::string> device_identity(const std::string& backend, const std::string& address);
int lock_device(const std::string& identity);

struct device_config {
    std::string address;
    std::string path;
    std::string backend;
    std::string name;
    uint32_t cache_mb{};

    bool load(const boost::property_tree::ptree&, const std::string& dir, int id, bool mkfs, bool force);
    bool write_spdk_config(const std::string& file) const;
    std::string bdev_name() const;
    bool load_layout(uint32_t shards) const;
    bool save_layout() const;

private:
    std::string _backend_file;
};
}
