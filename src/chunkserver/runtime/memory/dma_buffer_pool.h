// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "runtime/memory/dma_buffer.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace runtime::memory {

// Fixed-size per-Shard pool for large DMA payloads. Capacity is reserved at
// initialization and allocation never falls back to an unbounded allocator.
class dma_buffer_pool {
public:
    struct config {
        uint32_t owner_shard{};
        int numa_node{-1};
        size_t block_size{};
        size_t block_count{};
        size_t alignment{4096};
        std::string name;
        bool range_reads{false};
    };

    struct region {
        void* data;
        size_t size;
    };

    struct statistics {
        size_t capacity_bytes{};
        size_t used_bytes{};
        size_t leased_payload_bytes{};
        size_t peak_used_bytes{};
        size_t allocations_failed{};
        size_t blocks_in_use{};
    };

    explicit dma_buffer_pool(config settings);
    dma_buffer_pool(const dma_buffer_pool&) = delete;
    dma_buffer_pool& operator=(const dma_buffer_pool&) = delete;
    ~dma_buffer_pool();

    bool init() noexcept;
    dma_buffer allocate(size_t logical_size, bool clear = false) noexcept;
    dma_buffer allocate_range(size_t io_size) noexcept;
    void close() noexcept;
    bool drained() const noexcept;
    statistics stats() const noexcept;
    size_t block_size() const noexcept;
    size_t block_count() const noexcept;
    size_t available_blocks() const noexcept;
    std::vector<region> regions() const;
    void* region_data() const noexcept;
    size_t region_capacity_bytes() const noexcept;
    bool owns(const dma_buffer& buffer) const noexcept;
    bool accepting() const noexcept;
    uint32_t owner_shard() const noexcept;
    int numa_node() const noexcept;
    bool initialized() const noexcept;

private:
    config _config;
    std::shared_ptr<detail::dma_buffer_pool_state> _state;
    std::vector<std::unique_ptr<dma_buffer_pool>> _range_pools;
};

} // namespace runtime::memory
