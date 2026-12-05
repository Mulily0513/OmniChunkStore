/* Copyright (c) 2026 OmniStorage contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#include "observability/logging_config.h"

#include <spdk/log.h>

#include <algorithm>
#include <cctype>
#include <optional>
#include <string>

namespace {

std::string lowercase(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char character) {
                       return static_cast<char>(std::tolower(character));
                   });
    return value;
}

std::optional<spdk_log_level> parse_level(const std::string& value) {
    const auto normalized = lowercase(value);
    if (normalized == "disabled" || normalized == "off") {
        return SPDK_LOG_DISABLED;
    }
    if (normalized == "error") {
        return SPDK_LOG_ERROR;
    }
    if (normalized == "warn" || normalized == "warning") {
        return SPDK_LOG_WARN;
    }
    if (normalized == "notice") {
        return SPDK_LOG_NOTICE;
    }
    if (normalized == "info") {
        return SPDK_LOG_INFO;
    }
    if (normalized == "debug") {
        return SPDK_LOG_DEBUG;
    }
    return std::nullopt;
}

}  // namespace

namespace chunkserver::log {

bool configure(const boost::property_tree::ptree& tree,
               spdk_app_opts& app_opts,
               std::string& error) {
    const auto configured_level = tree.get_optional<std::string>("log_level");
    const auto level = parse_level(configured_level.value_or("notice"));
    if (!level) {
        error = "log_level must be one of disabled, error, warn, notice, info, or debug";
        return false;
    }
    app_opts.print_level = *level;

    const auto components = tree.get_child_optional("log_components");
    if (!components) {
        return true;
    }

    for (const auto& entry : *components) {
        const auto component = entry.second.get_value<std::string>();
        if (component.empty() || spdk_log_set_flag(component.c_str()) != 0) {
            error = "unknown or empty SPDK log component: " + component;
            return false;
        }
    }
    return true;
}

}  // namespace chunkserver::log
