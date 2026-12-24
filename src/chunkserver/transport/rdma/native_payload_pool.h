#pragma once

#include "transport/rdma/split_frame.h"
#include <infiniband/verbs.h>
#include <atomic>
#include <bit>
#include <cstdlib>
#include <memory>
#include <optional>

namespace msg::rdma {

class native_payload_pool : public std::enable_shared_from_this<native_payload_pool> {
public:
    static constexpr size_t slot_size = split_frame::max_payload_size;
    static constexpr unsigned slot_count = 8;

    static std::shared_ptr<native_payload_pool> create(ibv_pd* pd) {
        auto pool = std::make_shared<native_payload_pool>();
        void* storage{};
        if (::posix_memalign(&storage, 4096, slot_count * slot_size)) return {};
        pool->_data.reset(static_cast<char*>(storage));
        pool->_mr = ::ibv_reg_mr(pd, storage, slot_count * slot_size,
                                IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
        return pool->_mr ? pool : nullptr;
    }

    ~native_payload_pool() { deregister(); }

    std::shared_ptr<char> acquire(size_t size) {
        if (!size || size > slot_size || !_accepting.load(std::memory_order_acquire)) return {};
        auto available = _available.load(std::memory_order_relaxed);
        while (available) {
            const auto index = std::countr_zero(available);
            const auto bit = uint32_t{1} << index;
            if (_available.compare_exchange_weak(available, available & ~bit, std::memory_order_acquire,
                                                std::memory_order_relaxed)) {
                return {_data.get() + index * slot_size, [pool = shared_from_this(), bit](char*) {
                    pool->_available.fetch_or(bit, std::memory_order_release);
                }};
            }
        }
        return {};
    }

    std::optional<uint32_t> remote_key(const char* data, size_t size) const noexcept {
        const auto base = reinterpret_cast<uintptr_t>(_data.get());
        const auto addr = reinterpret_cast<uintptr_t>(data);
        if (!_mr || !size || size > slot_size || addr < base || addr - base >= slot_count * slot_size ||
            (addr - base) % slot_size > slot_size - size) return std::nullopt;
        return _mr->rkey;
    }

    uint32_t local_key() const noexcept { return _mr->lkey; }

    void deregister() noexcept {
        _accepting.store(false, std::memory_order_release);
        if (_mr && ::ibv_dereg_mr(_mr)) std::_Exit(EXIT_FAILURE);
        _mr = nullptr;
    }

private:
    std::unique_ptr<char, decltype(&std::free)> _data{nullptr, &std::free};
    std::atomic<uint32_t> _available{(1u << slot_count) - 1};
    std::atomic<bool> _accepting{true};
    ibv_mr* _mr{};
};

} // namespace msg::rdma
