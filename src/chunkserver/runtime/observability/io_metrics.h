// SPDX-License-Identifier: MulanPSL-2.0
#pragma once

#include <cstdint>
#include <memory>

namespace prometheus { class Registry; }

namespace observability {

// Bounded diagnostic labels, not Chunk IDs or exact payload lengths.
constexpr const char* object_size_class(uint64_t bytes) noexcept {
    if (bytes == 0) return "empty";
    if (bytes <= 256 * 1024) return "le_256k";
    if (bytes <= 1024 * 1024) return "le_1m";
    if (bytes <= 4 * 1024 * 1024) return "le_4m";
    return "gt_4m";
}

// Shared metric families for I/O that spans Transport, PG and LocalStore.
class io_metrics {
public:
    explicit io_metrics(prometheus::Registry& registry);
    ~io_metrics();

    void observe_stage(const char* operation,
                   const char* stage,
                   uint64_t elapsed_us,
                   int result) noexcept;
    void observe_object_stage(const char* operation, const char* stage,
                          uint64_t bytes, uint64_t elapsed_us, int result) noexcept;

private:
    struct impl;
    std::unique_ptr<impl> _impl;
};

void set_io_metrics(io_metrics* metrics) noexcept;

void observe_stage(const char* operation,
                   const char* stage,
                   uint64_t elapsed_us,
                   int result) noexcept;
void observe_object_stage(const char* operation, const char* stage,
                          uint64_t bytes, uint64_t elapsed_us, int result) noexcept;

} // namespace observability
