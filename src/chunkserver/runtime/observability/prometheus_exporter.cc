// SPDX-License-Identifier: MulanPSL-2.0
#include "prometheus_exporter.h"

#include <prometheus/exposer.h>
#include <prometheus/registry.h>

namespace runtime {

prometheus_exporter::prometheus_exporter(const std::string& address)
    : _registry(std::make_shared<prometheus::Registry>()),
      _exposer(std::make_unique<prometheus::Exposer>(address)) {}

prometheus_exporter::~prometheus_exporter() = default;

void prometheus_exporter::start() {
    _exposer->RegisterCollectable(_registry);
}

}  // namespace runtime
