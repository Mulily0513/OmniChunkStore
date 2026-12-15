/* Copyright (c) 2026 OmniStore contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#include "runtime/config/config.h"
#include "cluster_schema.h"

#include <boost/property_tree/json_parser.hpp>

#include <exception>
#include <charconv>
#include <sstream>
#include <fstream>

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

std::optional<uint64_t> validate_unsigned(const char* daemon, const char* key, const std::string& value) {
    static const auto schema = [] {
        boost::property_tree::ptree tree;
        std::istringstream input(cluster_config_schema);
        boost::property_tree::read_json(input, tree);
        return tree;
    }();
    for (const auto& entry : schema) {
        const auto& field = entry.second;
        if (field.get<std::string>("name") != key || field.get<std::string>("type") != "uint64") continue;
        const auto limits = field.get_child_optional(std::string("daemons.") + daemon);
        if (!limits) return std::nullopt;
        uint64_t parsed{};
        const auto* end = value.data() + value.size();
        const auto result = std::from_chars(value.data(), end, parsed);
        if (result.ec != std::errc{} || result.ptr != end || std::to_string(parsed) != value ||
            parsed < limits->get<uint64_t>("min") || parsed > limits->get<uint64_t>("max")) return std::nullopt;
        return parsed;
    }
    return std::nullopt;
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

}  // namespace chunkserver::config
