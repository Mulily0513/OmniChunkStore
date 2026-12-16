// SPDX-License-Identifier: MulanPSL-2.0
#include "io_metrics.h"
#include "metric_handles.h"

#include <atomic>
#include <string>
#include <string_view>
#include <tuple>
#include <prometheus/histogram.h>
#include <prometheus/registry.h>

namespace observability {

struct io_metrics::impl {
    explicit impl(prometheus::Registry& registry)
      : stage_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_stage_duration_seconds")
          .Help("ChunkServer request stage duration in seconds.")
          .Register(registry))
      , object_stage_duration(&prometheus::BuildHistogram()
          .Name("omnistore_chunkserver_object_stage_duration_seconds")
          .Help("Object stages by bounded payload-size class; includes queue and completion wait.")
          .Register(registry)) {}

    prometheus::Family<prometheus::Histogram>* stage_duration;
    prometheus::Family<prometheus::Histogram>* object_stage_duration;

    using stage_key = std::tuple<std::string, std::string, bool>;
    using object_stage_key = std::tuple<std::string, std::string, std::string, bool>;
    metric_handles<stage_key, prometheus::Histogram> stage_handles;
    metric_handles<object_stage_key, prometheus::Histogram> object_stage_handles;
};

namespace {
std::atomic<io_metrics*> global_metrics{nullptr};

const char* result_name(int result) noexcept {
    return result == 0 ? "ok" : "error";
}
} // namespace

io_metrics::io_metrics(prometheus::Registry& registry)
  : _impl(std::make_unique<impl>(registry)) {}

io_metrics::~io_metrics() = default;

namespace {
const prometheus::Histogram::BucketBoundaries k_duration_buckets{
  0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0,
};
} // namespace

void io_metrics::observe_stage(const char* operation,
                            const char* stage,
                            const uint64_t elapsed_us,
                            const int result) noexcept {
    if (!_impl || !operation || !stage) {
        return;
    }
    try {
        _impl->stage_handles.get(std::tuple{std::string_view(operation), std::string_view(stage), result != 0},
          [&]() -> auto& {
            return _impl->stage_duration->Add(
              {{"operation", operation}, {"stage", stage}, {"result", result_name(result)}},
              k_duration_buckets);
          }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
    } catch (...) {
        // Metrics must never change the success or failure of a storage RPC.
    }
}

void io_metrics::observe_object_stage(const char* operation, const char* stage,
                                  uint64_t bytes, uint64_t elapsed_us, int result) noexcept {
    if (!_impl || !operation || !stage) return;
    const auto size = object_size_class(bytes);
    try {
        _impl->object_stage_handles.get(std::tuple{std::string_view(operation), std::string_view(stage),
            std::string_view(size), result != 0}, [&]() -> auto& {
            return _impl->object_stage_duration->Add(
              {{"operation", operation}, {"stage", stage}, {"size_class", size},
               {"result", result_name(result)}}, k_duration_buckets);
        }).Observe(static_cast<double>(elapsed_us) / 1'000'000.0);
    } catch (...) {
        // Observability must never alter storage success/failure.
    }
}

void set_io_metrics(io_metrics* metrics) noexcept {
    global_metrics.store(metrics, std::memory_order_release);
}

void observe_stage(const char* operation,
                   const char* stage,
                   const uint64_t elapsed_us,
                   const int result) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) {
        metrics->observe_stage(operation, stage, elapsed_us, result);
    }
}

void observe_object_stage(const char* operation, const char* stage,
                          uint64_t bytes, uint64_t elapsed_us, int result) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_object_stage(operation, stage, bytes, elapsed_us, result);
}

} // namespace observability
