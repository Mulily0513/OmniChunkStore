// SPDX-License-Identifier: MulanPSL-2.0
#include "bdev_metrics.h"

#include <limits>
#include <prometheus/registry.h>
#include <spdk/bdev.h>

namespace observability {

bdev_metrics::bdev_metrics(prometheus::Registry& registry)
  : spdk_bdev_queue_depth(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_bdev_queue_depth")
          .Help("Latest SPDK bdev queue-depth sample.")
          .Register(registry))
  , spdk_bdev_io_time_us(&prometheus::BuildGauge()
          .Name("omnistore_chunkserver_spdk_bdev_io_time_microseconds")
          .Help("Cumulative SPDK bdev I/O time in microseconds.")
          .Register(registry)) {}

void bdev_metrics::sample() {
    std::string bdev_name_copy;
    {
        std::lock_guard bdev_lock(_mutex);
        bdev_name_copy = _name;
    }
    if (!bdev_name_copy.empty()) {
        auto* bdev = spdk_bdev_get_by_name(bdev_name_copy.c_str());
        if (bdev) {
            if (spdk_bdev_get_qd_sampling_period(bdev) == 0) {
                spdk_bdev_set_qd_sampling_period(bdev, 1000);
            }
            const auto queue_depth = spdk_bdev_get_qd(bdev);
            if (queue_depth != std::numeric_limits<uint64_t>::max()) {
                spdk_bdev_queue_depth->Add({}).Set(static_cast<double>(queue_depth));
            }
            spdk_bdev_io_time_us->Add({}).Set(static_cast<double>(spdk_bdev_get_io_time(bdev)));
        }
    }
}

void bdev_metrics::set_name(const char* name) noexcept {
    try {
        std::lock_guard lock(_mutex);
        _name = name ? name : "";
    } catch (...) {
    }
}

}  // namespace observability
