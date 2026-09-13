/* Copyright (c) 2026 OmniStore contributors.
 * omnistore is licensed under Mulan PSL v2.
 */

#pragma once

#include <string>

#include <boost/property_tree/ptree.hpp>

namespace chunkserver::config {

// Load the ChunkServer JSON configuration without coupling file parsing to
// the OSD lifecycle and SPDK startup code.
bool load_json(const std::string& path,
               boost::property_tree::ptree& tree,
               std::string& error);

}  // namespace chunkserver::config
