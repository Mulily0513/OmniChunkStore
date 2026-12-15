// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <mutex>
#include <string>
#include <prometheus/gauge.h>

namespace prometheus { class Registry; }

namespace observability {
class bdev_metrics {
public:
    explicit bdev_metrics(prometheus::Registry&);
    void sample();
    void set_name(const char*) noexcept;

private:
    prometheus::Family<prometheus::Gauge>* spdk_bdev_queue_depth;
    prometheus::Family<prometheus::Gauge>* spdk_bdev_io_time_us;
    std::mutex _mutex;
    std::string _name;
};
}  // namespace observability
