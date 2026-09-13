/* Copyright (c) 2026 OmniStorage contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#pragma once

#include <string>

#include <boost/property_tree/ptree.hpp>
#include <spdk/event.h>

namespace chunkserver::log {

// Apply the ChunkServer logging settings to SPDK. This configures SPDK's
// existing logger; it does not introduce a second logging abstraction.
bool configure(const boost::property_tree::ptree& tree,
               spdk_app_opts& app_opts,
               std::string& error);

}  // namespace chunkserver::log
