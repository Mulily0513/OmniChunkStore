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
