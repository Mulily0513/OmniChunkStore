/* Copyright (c) 2026 OmniStore contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#pragma once

#include <string>
#include <optional>

#include <boost/property_tree/ptree.hpp>

namespace chunkserver::config {

// Load the ChunkServer JSON configuration without coupling file parsing to
// the OSD lifecycle and SPDK startup code.
bool load_json(const std::string& path,
               boost::property_tree::ptree& tree,
               std::string& error);

}  // namespace chunkserver::config

struct spdk_app_opts;

namespace chunkserver::config {
std::optional<std::string> read_state(const std::string& path);
bool write_state(const std::string& path, const std::string& data);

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
}
