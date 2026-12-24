// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#include "runtime/memory/dma_buffer_pool.h"

#include <spdk/env.h>
#include <spdk/log.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <new>
#include <utility>
#include <vector>

namespace runtime::memory::detail {

struct dma_buffer_slot {
    std::atomic<size_t> references{0};
    size_t index{};
    size_t leased_bytes{};
};

struct dma_buffer_pool_state {
    uint32_t owner_shard{};
    int numa_node{SPDK_ENV_SOCKET_ID_ANY};
    size_t block_size{};
    size_t block_count{};
    void* region{};
    spdk_mempool* free_slots{};
    std::atomic<size_t> in_use{0};
    std::atomic<size_t> leased_payload_bytes{0};
    std::atomic<size_t> peak_in_use{0};
    std::atomic<size_t> allocation_failures{0};
    std::atomic<bool> accepting{true};

    ~dma_buffer_pool_state() {
        if (free_slots) spdk_mempool_free(free_slots);
        if (region) spdk_free(region);
    }
};

} // namespace runtime::memory::detail

namespace runtime::memory {

std::optional<buffer_view> buffer_view::subview(size_t offset, size_t length) const noexcept {
    if (offset > _size || length > _size - offset) return std::nullopt;
    return buffer_view{_data ? _data + offset : nullptr, length};
}

dma_buffer::dma_buffer(std::shared_ptr<detail::dma_buffer_pool_state> state,
                       detail::dma_buffer_slot* slot, size_t size) noexcept
  : _state(std::move(state)), _slot(slot), _size(size) {}

dma_buffer::dma_buffer(const dma_buffer& other) noexcept
  : _state(other._state), _slot(other._slot), _size(other._size) {
    if (_slot) _slot->references.fetch_add(1, std::memory_order_relaxed);
}

dma_buffer& dma_buffer::operator=(const dma_buffer& other) noexcept {
    if (this == &other) return *this;
    dma_buffer copy(other);
    *this = std::move(copy);
    return *this;
}

dma_buffer::dma_buffer(dma_buffer&& other) noexcept
  : _state(std::move(other._state)), _slot(std::exchange(other._slot, nullptr)),
    _size(std::exchange(other._size, 0)) {}

dma_buffer& dma_buffer::operator=(dma_buffer&& other) noexcept {
    if (this == &other) return *this;
    release();
    _state = std::move(other._state);
    _slot = std::exchange(other._slot, nullptr);
    _size = std::exchange(other._size, 0);
    return *this;
}

dma_buffer::~dma_buffer() { release(); }

char* dma_buffer::data() noexcept {
    if (!_slot || !_state) return nullptr;
    return static_cast<char*>(_state->region) + _slot->index * _state->block_size;
}

const char* dma_buffer::data() const noexcept {
    if (!_slot || !_state) return nullptr;
    return static_cast<const char*>(_state->region) + _slot->index * _state->block_size;
}

size_t dma_buffer::capacity() const noexcept { return _slot && _state ? _state->block_size : 0; }
uint32_t dma_buffer::owner_shard() const noexcept { return _state ? _state->owner_shard : UINT32_MAX; }
int dma_buffer::numa_node() const noexcept { return _state ? _state->numa_node : SPDK_ENV_SOCKET_ID_ANY; }

bool dma_buffer::set_size(size_t size) noexcept {
    if (!_slot || size > capacity()) return false;
    _size = size;
    return true;
}

std::optional<buffer_view> dma_buffer::view(size_t offset, size_t length) const noexcept {
    if (!_slot || offset > _size || length > _size - offset) return std::nullopt;
    return buffer_view{data() + offset, length};
}

void dma_buffer::release() noexcept {
    if (!_slot) {
        _state.reset();
        _size = 0;
        return;
    }
    auto* slot = std::exchange(_slot, nullptr);
    if (slot->references.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        _state->leased_payload_bytes.fetch_sub(slot->leased_bytes, std::memory_order_relaxed);
        _state->in_use.fetch_sub(1, std::memory_order_relaxed);
        spdk_mempool_put(_state->free_slots, slot);
    }
    _size = 0;
    _state.reset();
}

dma_buffer_pool::dma_buffer_pool(config settings) : _config(std::move(settings)) {}

dma_buffer_pool::~dma_buffer_pool() { close(); }

bool dma_buffer_pool::init() noexcept {
    if (_state) return true;
    constexpr size_t max_alignment = std::numeric_limits<size_t>::max();
    if (_config.block_size == 0 || _config.block_count == 0 || _config.alignment == 0 ||
        (_config.alignment & (_config.alignment - 1)) != 0 ||
        _config.block_size % _config.alignment != 0 ||
        _config.block_count > std::numeric_limits<uint32_t>::max() ||
        _config.block_size > max_alignment / _config.block_count) return false;

    try {
        auto state = std::make_shared<detail::dma_buffer_pool_state>();
        state->owner_shard = _config.owner_shard;
        state->numa_node = _config.numa_node;
        state->block_size = _config.block_size;
        state->block_count = _config.block_count;
        const size_t bytes = _config.block_size * _config.block_count;
        state->region = spdk_malloc(bytes, _config.alignment, nullptr,
                                     _config.numa_node, SPDK_MALLOC_DMA);
        if (!state->region) return false;

        const auto pool_name = _config.name.empty() ? "shard_dma_buffer_pool" : _config.name.c_str();
        state->free_slots = spdk_mempool_create(pool_name, _config.block_count,
                                                sizeof(detail::dma_buffer_slot), 0,
                                                _config.numa_node);
        if (!state->free_slots) return false;

        std::vector<detail::dma_buffer_slot*> slots;
        slots.reserve(_config.block_count);
        for (size_t i = 0; i < _config.block_count; ++i) {
            auto* slot = static_cast<detail::dma_buffer_slot*>(spdk_mempool_get(state->free_slots));
            if (!slot) return false;
            new (slot) detail::dma_buffer_slot{};
            slot->index = i;
            slots.push_back(slot);
        }
        for (auto* slot : slots) spdk_mempool_put(state->free_slots, slot);
        std::vector<std::unique_ptr<dma_buffer_pool>> range_pools;
        if (_config.range_reads) {
            for (size_t bytes = 32 * 1024; bytes <= _config.block_size / 2; bytes *= 2) {
                auto settings = _config;
                settings.name = "range_" + std::to_string(settings.owner_shard) + "_" + std::to_string(bytes);
                settings.block_size = bytes;
                settings.block_count = std::max<size_t>(1, 2 * 1024 * 1024 / bytes);
                settings.range_reads = false;
                auto pool = std::make_unique<dma_buffer_pool>(std::move(settings));
                if (!pool->init()) return false;
                range_pools.push_back(std::move(pool));
            }
        }
        _range_pools = std::move(range_pools);
        _state = std::move(state);
        return true;
    } catch (...) {
        return false;
    }
}

dma_buffer dma_buffer_pool::allocate(size_t logical_size, bool clear) noexcept {
    if (logical_size == 0) return {};
    auto state = _state;
    if (!state || !state->accepting.load(std::memory_order_acquire) ||
        logical_size > state->block_size) {
        if (state) state->allocation_failures.fetch_add(1, std::memory_order_relaxed);
        return {};
    }
    auto* slot = static_cast<detail::dma_buffer_slot*>(spdk_mempool_get(state->free_slots));
    if (!slot) {
        state->allocation_failures.fetch_add(1, std::memory_order_relaxed);
        return {};
    }
    slot->leased_bytes = logical_size;
    state->leased_payload_bytes.fetch_add(logical_size, std::memory_order_relaxed);
    slot->references.store(1, std::memory_order_relaxed);
    const auto used = state->in_use.fetch_add(1, std::memory_order_relaxed) + 1;
    auto peak = state->peak_in_use.load(std::memory_order_relaxed);
    while (used > peak && !state->peak_in_use.compare_exchange_weak(
               peak, used, std::memory_order_relaxed, std::memory_order_relaxed)) {}
    dma_buffer result{std::move(state), slot, logical_size};
    if (clear) std::memset(result.data(), 0, logical_size);
    return result;
}

dma_buffer dma_buffer_pool::allocate_range(size_t io_size) noexcept {
    for (const auto& pool : _range_pools) {
        if (io_size > pool->block_size()) continue;
        if (auto payload = pool->allocate(io_size)) return payload;
        if (io_size < 1024 * 1024) return {};
    }
    return allocate(io_size);
}

void dma_buffer_pool::close() noexcept {
    if (_state) _state->accepting.store(false, std::memory_order_release);
    for (const auto& pool : _range_pools) pool->close();
}

bool dma_buffer_pool::drained() const noexcept {
    return (!_state || (!accepting() && _state.use_count() == 1)) &&
        std::all_of(_range_pools.begin(), _range_pools.end(), [](const auto& pool) { return pool->drained(); });
}

dma_buffer_pool::statistics dma_buffer_pool::stats() const noexcept {
    if (!_state) return {};
    const auto used = _state->in_use.load(std::memory_order_relaxed);
    statistics result{
        .capacity_bytes = _state->block_size * _state->block_count,
        .used_bytes = used * _state->block_size,
        .leased_payload_bytes = _state->leased_payload_bytes.load(std::memory_order_relaxed),
        .peak_used_bytes = _state->peak_in_use.load(std::memory_order_relaxed) * _state->block_size,
        .allocations_failed = _state->allocation_failures.load(std::memory_order_relaxed),
        .blocks_in_use = used,
    };
    for (const auto& pool : _range_pools) {
        const auto tier = pool->stats();
        result.capacity_bytes += tier.capacity_bytes;
        result.used_bytes += tier.used_bytes;
        result.leased_payload_bytes += tier.leased_payload_bytes;
        result.peak_used_bytes += tier.peak_used_bytes;
        result.allocations_failed += tier.allocations_failed;
        result.blocks_in_use += tier.blocks_in_use;
    }
    return result;
}

size_t dma_buffer_pool::block_size() const noexcept { return _config.block_size; }
size_t dma_buffer_pool::block_count() const noexcept { return _config.block_count; }
size_t dma_buffer_pool::available_blocks() const noexcept {
    const auto used = _state ? _state->in_use.load(std::memory_order_relaxed) : 0;
    return used <= _config.block_count ? _config.block_count - used : 0;
}
std::vector<dma_buffer_pool::region> dma_buffer_pool::regions() const {
    if (!_state) return {};
    std::vector<region> result;
    result.reserve(1 + _range_pools.size());
    result.push_back({region_data(), region_capacity_bytes()});
    for (const auto& pool : _range_pools)
        result.push_back({pool->region_data(), pool->region_capacity_bytes()});
    return result;
}

void* dma_buffer_pool::region_data() const noexcept { return _state ? _state->region : nullptr; }
size_t dma_buffer_pool::region_capacity_bytes() const noexcept {
    return _state ? _state->block_size * _state->block_count : 0;
}
bool dma_buffer_pool::owns(const dma_buffer& buffer) const noexcept {
    return _state && buffer._slot && buffer._state == _state;
}
bool dma_buffer_pool::accepting() const noexcept {
    return _state && _state->accepting.load(std::memory_order_acquire);
}
uint32_t dma_buffer_pool::owner_shard() const noexcept { return _config.owner_shard; }
int dma_buffer_pool::numa_node() const noexcept { return _config.numa_node; }
bool dma_buffer_pool::initialized() const noexcept { return static_cast<bool>(_state); }

} // namespace runtime::memory
