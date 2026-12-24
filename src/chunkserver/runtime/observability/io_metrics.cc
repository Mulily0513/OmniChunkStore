// SPDX-License-Identifier: MulanPSL-2.0
#include "io_metrics.h"
#include "metric_handles.h"

#include <array>
#include <atomic>
#include <string>
#include <string_view>
#include <tuple>
#include <prometheus/counter.h>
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
          .Register(registry))
      , immutable_write_ops(prometheus::BuildCounter()
          .Name("omnistore_chunkserver_immutable_payload_write_total")
          .Help("Immutable writes submitted to storage by payload path.")
          .Register(registry))
      , immutable_write_bytes(prometheus::BuildCounter()
          .Name("omnistore_chunkserver_immutable_payload_write_bytes_total")
          .Help("Logical immutable payload bytes submitted to storage by payload path.")
          .Register(registry))
      , pg_copy_ops(&immutable_write_ops.Add({{"path", "pg_copy"}}))
      , pg_copy_bytes(&immutable_write_bytes.Add({{"path", "pg_copy"}}))
      , borrowed_ops(&immutable_write_ops.Add({{"path", "borrowed"}}))
      , borrowed_bytes(&immutable_write_bytes.Add({{"path", "borrowed"}})) {
        auto& operations = prometheus::BuildCounter()
            .Name("omnistore_chunkserver_immutable_payload_path_total")
            .Help("Immutable logical payload copies and fallback events by stage.")
            .Register(registry);
        auto& bytes = prometheus::BuildCounter()
            .Name("omnistore_chunkserver_immutable_payload_path_bytes_total")
            .Help("Immutable logical bytes affected by each copy or fallback stage.")
            .Register(registry);
        constexpr std::array stages{"rpc_decode", "pg_prepare", "pg_read_inline", "rdma_encode",
                                    "rdma_staging", "alignment_fallback", "protocol_fallback"};
        static_assert(stages.size() == static_cast<size_t>(payload_stage::count));
        for (size_t idx = 0; idx != stages.size(); ++idx) {
            payload_paths[idx] = {&operations.Add({{"stage", stages[idx]}}), &bytes.Add({{"stage", stages[idx]}})};
        }
    }

    prometheus::Family<prometheus::Histogram>* stage_duration;
    prometheus::Family<prometheus::Histogram>* object_stage_duration;
    prometheus::Family<prometheus::Counter>& immutable_write_ops;
    prometheus::Family<prometheus::Counter>& immutable_write_bytes;
    prometheus::Counter* pg_copy_ops;
    prometheus::Counter* pg_copy_bytes;
    prometheus::Counter* borrowed_ops;
    prometheus::Counter* borrowed_bytes;
    std::array<std::pair<prometheus::Counter*, prometheus::Counter*>,
               static_cast<size_t>(payload_stage::count)> payload_paths;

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

void io_metrics::observe_payload(payload_stage stage, uint64_t bytes) noexcept {
    if (!bytes) return;
    const auto& [operations, volume] = _impl->payload_paths[static_cast<size_t>(stage)];
    operations->Increment();
    volume->Increment(static_cast<double>(bytes));
}

void observe_payload(payload_stage stage, uint64_t bytes) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_payload(stage, bytes);
}

void io_metrics::observe_immutable_write(uint64_t bytes, bool borrowed) noexcept {
    if (!bytes) return;
    (borrowed ? _impl->borrowed_ops : _impl->pg_copy_ops)->Increment();
    (borrowed ? _impl->borrowed_bytes : _impl->pg_copy_bytes)->Increment(static_cast<double>(bytes));
}

void observe_immutable_write(uint64_t bytes, bool borrowed) noexcept {
    auto* metrics = global_metrics.load(std::memory_order_acquire);
    if (metrics) metrics->observe_immutable_write(bytes, borrowed);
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
