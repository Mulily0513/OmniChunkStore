// Copyright (c) 2023-2024 ChinaUnicom
// omnistore is licensed under Mulan PSL v2.
#pragma once

#include <infiniband/verbs.h>
#include <spdk/env.h>
#include <spdk/log.h>

#include "runtime/memory/dma_buffer_pool.h"
#include "transport/rdma/unavailable.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace msg::rdma {
inline std::atomic<size_t> shared_payload_mr_count{0};

enum class memory_backend { spdk_dma, registered_heap };

inline size_t max_connection_payload_blocks(size_t pool_blocks) noexcept {
    return pool_blocks ? std::max<size_t>(1, std::min<size_t>(4, pool_blocks / 4)) : 0;
}

inline bool can_reserve_connection_payload_blocks(
    size_t inflight_blocks, size_t demand_blocks, size_t pool_blocks) noexcept {
    if (!demand_blocks || !pool_blocks) return true;
    const auto cap = max_connection_payload_blocks(pool_blocks);
    return inflight_blocks == 0
        ? demand_blocks <= pool_blocks
        : (demand_blocks <= cap && inflight_blocks <= cap - demand_blocks);
}


template<typename work_request_type>
class memory_pool {
public:
    struct net_context {
        ibv_mr* mr{};
        work_request_type wr{};
        ibv_sge sge{};
        runtime::memory::dma_buffer payload{};
        char* data{};
        bool in_use{};
    };

    memory_pool() = delete;

    // Without payload_pool, each context owns one registered DMA slice. With
    // payload_pool, contexts borrow slices from a shared Runtime allocation and
    // each Runtime region is registered at startup for this Protection Domain.
    memory_pool(ibv_pd* pd, std::string name, size_t capacity, size_t element_size,
                size_t cache_size = 0, int sock_id = SPDK_ENV_SOCKET_ID_ANY,
                std::shared_ptr<runtime::memory::dma_buffer_pool> payload_pool = {},
                memory_backend backend = memory_backend::spdk_dma)
      : _capacity(capacity), _element_size(element_size), _name(std::move(name)),
        _backend(backend), _payload_pool(std::move(payload_pool)) {
        (void)cache_size;
        if (!pd || !_capacity || !_element_size ||
            _element_size > std::numeric_limits<uint32_t>::max() ||
            _element_size > std::numeric_limits<size_t>::max() / _capacity ||
            sizeof(net_context) > std::numeric_limits<size_t>::max() / _capacity)
            throw std::invalid_argument("invalid RDMA memory pool capacity or element size");


        try {
            _available.reserve(_capacity);
            _net_ctx_ptr = static_cast<net_context*>(allocate_storage(sizeof(net_context) * _capacity, sock_id));
            if (!_net_ctx_ptr) throw unavailable("allocate RDMA network contexts failed");
            for (; _constructed_count < _capacity; ++_constructed_count)
                new (&_net_ctx_ptr[_constructed_count]) net_context{};

            if (_payload_pool) {
                const auto regions = _payload_pool->regions();
                if (regions.empty() || regions.front().size < _element_size ||
                    _payload_pool->block_size() < _element_size)
                    throw std::invalid_argument("Runtime DMA payload pool is smaller than RDMA element size");
                _shared_mrs.reserve(regions.size());
                for (const auto& region : regions) {
                    auto* mr = ::ibv_reg_mr(pd, region.data, region.size,
                                            IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
                    if (!mr) {
                        const int error = errno;
                        throw unavailable("register Runtime DMA pool failed: " +
                                                 std::string(std::strerror(error)));
                    }
                    _shared_mrs.push_back(mr);
                    shared_payload_mr_count.fetch_add(1, std::memory_order_relaxed);
                }
                for (size_t i = 0; i < _capacity; ++i)
                    _available.push_back(&_net_ctx_ptr[i]);
            } else {
                _data_ptr = allocate_storage(_element_size * _capacity, sock_id);
                if (!_data_ptr) throw unavailable("allocate RDMA payload region failed");
                auto* data = static_cast<uint8_t*>(_data_ptr);
                for (size_t i = 0; i < _capacity; ++i) {
                    auto* ctx = &_net_ctx_ptr[i];
                    auto* mr = ::ibv_reg_mr(pd, data + i * _element_size, _element_size,
                        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ);
                    if (!mr) {
                        const int error = errno;
                        throw unavailable("ibv_reg_mr failed: " +
                                                 std::string(std::strerror(error)));
                    }
                    ctx->mr = mr;
                    ctx->data = static_cast<char*>(mr->addr);
                    ctx->sge.addr = reinterpret_cast<uint64_t>(ctx->data);
                    ctx->sge.length = static_cast<uint32_t>(_element_size);
                    ctx->sge.lkey = mr->lkey;
                    ctx->wr.num_sge = 1;
                    ctx->wr.sg_list = &ctx->sge;
                    ++_registered_count;
                    _available.push_back(ctx);
                }
            }
        } catch (...) {
            if (!release_storage()) std::_Exit(EXIT_FAILURE);
            throw;
        }
    }

    memory_pool(const memory_pool&) = delete;
    memory_pool(memory_pool&&) = delete;
    memory_pool& operator=(const memory_pool&) = delete;
    memory_pool& operator=(memory_pool&&) = delete;

    ~memory_pool() noexcept { close(); }

    net_context* get() noexcept {
        if (_closing || _available.empty()) return nullptr;
        runtime::memory::dma_buffer payload;
        if (_payload_pool) {
            payload = _payload_pool->allocate(_element_size);
            if (!payload) return nullptr;
        }
        auto* ctx = _available.back();
        _available.pop_back();
        if (_payload_pool) {
            ctx->mr = _shared_mrs.front();
            ctx->payload = std::move(payload);
            ctx->data = ctx->payload.data();
            ctx->sge.addr = reinterpret_cast<uint64_t>(ctx->data);
            ctx->sge.length = static_cast<uint32_t>(_element_size);
            ctx->sge.lkey = ctx->mr->lkey;
            ctx->wr.num_sge = 1;
            ctx->wr.sg_list = &ctx->sge;
        }
        ctx->in_use = true;
        return ctx;
    }

    net_context* get_contiguous(size_t length) noexcept {
        if (!_payload_pool || !length || length > _payload_pool->block_size() ||
            _available.empty() || !has_payload_capacity(length)) return nullptr;
        return get(_payload_pool->allocate(length), 0, length);
    }

    bool can_borrow(const runtime::memory::dma_buffer& payload,
                    size_t offset, size_t length) const noexcept {
        return borrow_region(payload, offset, length) != nullptr;
    }

    // Borrow an existing Runtime allocation without copying or allocating
    // another payload slot. The context keeps the same lease until put().
    net_context* get(runtime::memory::dma_buffer payload,
                     size_t offset, size_t length) noexcept {
        if (_available.empty()) return nullptr;
        auto* region = borrow_region(payload, offset, length);
        if (!region) return nullptr;

        auto* ctx = _available.back();
        _available.pop_back();
        ctx->mr = region;
        ctx->payload = std::move(payload);
        ctx->data = ctx->payload.data() + offset;
        ctx->sge.addr = reinterpret_cast<uint64_t>(ctx->data);
        ctx->sge.length = static_cast<uint32_t>(length);
        ctx->sge.lkey = ctx->mr->lkey;
        ctx->wr.num_sge = 1;
        ctx->wr.sg_list = &ctx->sge;
        ctx->in_use = true;
        return ctx;
    }

    void put(net_context* ctx) noexcept {
        if (!ctx || _is_free || !ctx->in_use) return;
        ctx->in_use = false;
        if (_payload_pool) {
            ctx->payload = {};
            ctx->data = nullptr;
        }
        ctx->sge.length = static_cast<uint32_t>(_element_size);
        _available.push_back(ctx); // Capacity was reserved during construction.
    }

    std::unique_ptr<net_context*[]> get_bulk(size_t n, size_t required_bytes = 0) {
        if (_closing || n > _available.size()) return nullptr;
        std::unique_ptr<net_context*[]> result(new (std::nothrow) net_context*[n]);
        if (n && !result) return nullptr;

        runtime::memory::dma_buffer shared_payload;
        size_t remaining = required_bytes;
        size_t offset = 0;
        if (_payload_pool && n) {
            if (!remaining) {
                if (_element_size > std::numeric_limits<size_t>::max() / n) return nullptr;
                remaining = n * _element_size;
            }
            if ((remaining - 1) / _element_size != n - 1 || !has_payload_capacity(remaining))
                return nullptr;
        }

        for (size_t i = 0; i < n; ++i) {
            if (_payload_pool && offset == shared_payload.size()) {
                const auto block = _payload_pool->block_size();
                const auto bytes = remaining <= block ? remaining : block - block % _element_size;
                shared_payload = _payload_pool->allocate(bytes);
                if (!shared_payload) {
                    put_bulk(std::move(result), i);
                    return nullptr;
                }
                remaining -= bytes;
                offset = 0;
            }
            auto* ctx = _available.back();
            _available.pop_back();
            if (_payload_pool) {
                ctx->mr = _shared_mrs.front();
                ctx->payload = shared_payload;
                ctx->data = shared_payload.data() + offset;
                ctx->sge.addr = reinterpret_cast<uint64_t>(ctx->data);
                ctx->sge.length = static_cast<uint32_t>(std::min(_element_size, shared_payload.capacity() - offset));
                offset += std::min(_element_size, shared_payload.size() - offset);
                ctx->sge.lkey = ctx->mr->lkey;
                ctx->wr.num_sge = 1;
                ctx->wr.sg_list = &ctx->sge;
            }
            ctx->in_use = true;
            result[i] = ctx;
        }
        return result;
    }

    void put_bulk(std::unique_ptr<net_context*[]> contexts, size_t n) noexcept {
        if (!contexts) return;
        for (size_t i = 0; i < n; ++i) put(contexts[i]);
    }

    size_t size() const noexcept { return _available.size(); }
    bool supports_payload(size_t contexts, size_t bytes) const noexcept {
        return contexts <= _capacity && (!_payload_pool ||
            required_payload_blocks(bytes) <= _payload_pool->block_count());
    }
    size_t element_size() const noexcept { return _element_size; }
    size_t payload_block_count() const noexcept { return _payload_pool ? _payload_pool->block_count() : 0; }
    size_t required_payload_blocks(size_t bytes) const noexcept {
        if (!_payload_pool) return 0;
        const auto block = _payload_pool->block_size();
        const auto span = block - block % _element_size;
        return bytes <= block ? 1 : 2 + (bytes - block - 1) / span;
    }
    bool has_payload_capacity(size_t bytes, bool preserve_receive_slot = false) const noexcept {
        if (_closing) return false;
        if (!_payload_pool) return true;
        if (!_payload_pool->accepting()) return false;
        const auto demand = required_payload_blocks(bytes);
        const auto reserve = preserve_receive_slot && demand < _payload_pool->block_count();
        return demand + reserve <= _payload_pool->available_blocks();
    }

private:
    ibv_mr* borrow_region(const runtime::memory::dma_buffer& payload, size_t offset,
                          size_t length) const noexcept {
        if (_closing || !_payload_pool || !_payload_pool->accepting() || !payload || !length ||
            offset > payload.size() || length > payload.size() - offset ||
            length > std::numeric_limits<uint32_t>::max()) return nullptr;
        const auto addr = reinterpret_cast<uintptr_t>(payload.data() + offset);
        for (auto* mr : _shared_mrs) {
            const auto base = reinterpret_cast<uintptr_t>(mr->addr);
            if (addr >= base && length <= mr->length && addr - base <= mr->length - length)
                return mr;
        }
        return nullptr;
    }

    void* allocate_storage(size_t size, int socket) const noexcept {
        constexpr size_t alignment = 4096;
        if (_backend == memory_backend::spdk_dma)
            return ::spdk_zmalloc(size, alignment, nullptr, socket, SPDK_MALLOC_DMA);
        void* storage = nullptr;
        if (::posix_memalign(&storage, alignment, size) != 0) return nullptr;
        std::memset(storage, 0, size);
        return storage;
    }

    void free_storage(void* storage) const noexcept {
        if (_backend == memory_backend::spdk_dma) ::spdk_free(storage);
        else std::free(storage);
    }

public:

    void close() noexcept {
        if (!free()) std::_Exit(EXIT_FAILURE);
    }

    // Keep registered memory alive when a caller failed to drain posted WRs.
    bool free() noexcept {
        if (_is_free) return true;
        if (_available.size() != _capacity) {
            SPDK_ERRLOG("RDMA memory pool %s still has %zu/%zu contexts available; retaining DMA memory\n",
                        _name.c_str(), _available.size(), _capacity);
            return false;
        }
        _closing = true;
        if (!release_storage()) return false;
        _is_free = true;
        return true;
    }

private:
    bool release_storage() noexcept {
        while (!_shared_mrs.empty()) {
            if (::ibv_dereg_mr(_shared_mrs.back()) != 0) {
                SPDK_ERRLOG("Cannot deregister shared DMA MR for pool %s\n", _name.c_str());
                return false;
            }
            _shared_mrs.pop_back();
            shared_payload_mr_count.fetch_sub(1, std::memory_order_relaxed);
        }
        if (!_payload_pool && _net_ctx_ptr) {
            for (size_t i = 0; i < _registered_count; ++i) {
                if (_net_ctx_ptr[i].mr) {
                    if (::ibv_dereg_mr(_net_ctx_ptr[i].mr) != 0) {
                        SPDK_ERRLOG("Cannot deregister DMA MR %zu for pool %s\n", i, _name.c_str());
                        return false;
                    }
                    _net_ctx_ptr[i].mr = nullptr;
                }
            }
        }
        if (_net_ctx_ptr) {
            for (size_t i = 0; i < _constructed_count; ++i)
                _net_ctx_ptr[i].~net_context();
            free_storage(_net_ctx_ptr);
            _net_ctx_ptr = nullptr;
        }
        if (_data_ptr) {
            free_storage(_data_ptr);
            _data_ptr = nullptr;
        }
        _registered_count = 0;
        _constructed_count = 0;
        _available.clear();
        _payload_pool.reset();
        return true;
    }

    size_t _capacity{};
    size_t _element_size{};
    std::string _name;
    memory_backend _backend;
    bool _is_free{};
    bool _closing{};
    size_t _registered_count{};
    size_t _constructed_count{};
    void* _data_ptr{};
    net_context* _net_ctx_ptr{};
    std::vector<ibv_mr*> _shared_mrs;
    std::shared_ptr<runtime::memory::dma_buffer_pool> _payload_pool;
    std::vector<net_context*> _available;
};

} // namespace msg::rdma
