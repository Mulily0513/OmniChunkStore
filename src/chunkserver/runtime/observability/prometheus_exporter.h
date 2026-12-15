// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <memory>
#include <string>

namespace prometheus {
class Exposer;
class Registry;
}

namespace runtime {

class prometheus_exporter {
public:
    explicit prometheus_exporter(const std::string& address);
    ~prometheus_exporter();

    prometheus::Registry& registry() noexcept { return *_registry; }
    void start();

private:
    std::shared_ptr<prometheus::Registry> _registry;
    std::unique_ptr<prometheus::Exposer> _exposer;
};

}  // namespace runtime
