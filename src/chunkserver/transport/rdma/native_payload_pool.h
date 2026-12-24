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
    static constexpr unsigned max_slot_count = 32;

    struct statistics {
        unsigned capacity, free, peak, reads, writes;
        uint64_t read_failures, write_failures;
    };

    static std::shared_ptr<native_payload_pool> create(ibv_pd* pd, unsigned slots = slot_count) {
        if (slots < 2 || slots > max_slot_count) return {};
        auto pool = std::make_shared<native_payload_pool>();
        pool->_slots = slots;
        pool->_available.store(static_cast<uint32_t>((uint64_t{1} << slots) - 1), std::memory_order_relaxed);
        void* storage{};
        if (::posix_memalign(&storage, 4096, slots * slot_size)) return {};
        pool->_data.reset(static_cast<char*>(storage));
        pool->_mr = ::ibv_reg_mr(pd, storage, slots * slot_size,
                                IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
        return pool->_mr ? pool : nullptr;
    }

    ~native_payload_pool() { deregister(); }

    std::shared_ptr<char> acquire(size_t size, bool write, bool shared_only = false) {
        if (!size || size > slot_size || !_accepting.load(std::memory_order_acquire)) return {};
        const auto dedicated = uint32_t{1} << (write ? _slots - 1 : 0);
        const auto reserved = (uint32_t{1} << (write ? 0 : _slots - 1)) | (shared_only ? dedicated : 0);
        const auto preferred = shared_only ? 0 : dedicated;
        auto available = _available.load(std::memory_order_relaxed);
        while (available & ~reserved) {
            const auto candidates = (available & preferred) ? preferred : (available & ~reserved);
            const auto index = std::countr_zero(candidates);
            const auto bit = uint32_t{1} << index;
            if (_available.compare_exchange_weak(available, available & ~bit, std::memory_order_acquire,
                                                std::memory_order_relaxed)) {
                auto& in_use = write ? _writes : _reads;
                in_use.fetch_add(1, std::memory_order_relaxed);
                auto used = _slots - std::popcount(available & ~bit);
                auto peak = _peak.load(std::memory_order_relaxed);
                while (peak < used && !_peak.compare_exchange_weak(peak, used, std::memory_order_relaxed)) {}
                return {_data.get() + index * slot_size, [pool = shared_from_this(), bit, write](char*) {
                    (write ? pool->_writes : pool->_reads).fetch_sub(1, std::memory_order_relaxed);
                    pool->_available.fetch_or(bit, std::memory_order_release);
                }};
            }
        }
        (write ? _write_failures : _read_failures).fetch_add(1, std::memory_order_relaxed);
        return {};
    }

    statistics stats() const noexcept {
        return {_slots, static_cast<unsigned>(std::popcount(_available.load(std::memory_order_relaxed))),
            _peak.load(std::memory_order_relaxed), _reads.load(std::memory_order_relaxed),
            _writes.load(std::memory_order_relaxed), _read_failures.load(std::memory_order_relaxed),
            _write_failures.load(std::memory_order_relaxed)};
    }

    std::optional<uint32_t> remote_key(const char* data, size_t size) const noexcept {
        const auto base = reinterpret_cast<uintptr_t>(_data.get());
        const auto addr = reinterpret_cast<uintptr_t>(data);
        if (!_mr || !size || size > slot_size || addr < base || addr - base >= _slots * slot_size ||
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
    unsigned _slots{};
    std::atomic<uint32_t> _available{};
    std::atomic<unsigned> _peak{}, _reads{}, _writes{};
    std::atomic<uint64_t> _read_failures{}, _write_failures{};
    std::atomic<bool> _accepting{true};
    ibv_mr* _mr{};
};

} // namespace msg::rdma
