#pragma once

#include <cstdint>

namespace observability {
struct client_io_counters {
    uint64_t read_ios{};
    uint64_t read_bytes{};
    uint64_t write_ios{};
    uint64_t write_bytes{};
};

inline thread_local client_io_counters shard_client_io;
}
