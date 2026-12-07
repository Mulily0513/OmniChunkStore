// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#pragma once

#include "runtime/simple_poller.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

struct ibv_mr;
struct ibv_pd;

namespace google::protobuf { class MessageLite; }

namespace msg::rdma {
class write_ring_registry {
public:
    class slot {
    public:
        slot() = default;
        slot(const slot&) = delete;
        slot& operator=(const slot&) = delete;
        slot(slot&& other) noexcept;
        slot& operator=(slot&& other) noexcept;
        ~slot() noexcept;

        const void* bytes() const noexcept { return data; }
        uint32_t capacity() const noexcept { return size; }
        uint64_t remote_address() const noexcept;
        uint32_t remote_key() const noexcept;

    private:
        friend class write_ring_registry;
        void* data{nullptr};
        ibv_mr* mr{nullptr};
        uint32_t size{0};
    };

    class queue {
    public:
        uint64_t id() const noexcept { return queue_id; }
        const std::vector<slot>& buffers() const noexcept { return slots; }

    private:
        friend class write_ring_registry;
        uint64_t queue_id{0};
        uint64_t lease_us{0};
        uint32_t slot_size{0};
        std::string peer_address;
        std::chrono::steady_clock::time_point lease_deadline;
        std::vector<slot> slots;
    };

    write_ring_registry();
    // Stop on the poller's owner after the transport has stopped accepting RPCs.
    void stop() noexcept;

    std::shared_ptr<const queue> acquire(ibv_pd* pd, const std::string& peer_address,
                                        uint32_t slot_count, uint32_t slot_size, uint64_t lease_us);
    int parse_slot(uint64_t queue_id, uint32_t slot_index, uint32_t size,
                   google::protobuf::MessageLite& message);

private:
    std::shared_ptr<const queue> get(uint64_t queue_id);
    std::shared_ptr<queue> create_write_ring(ibv_pd* pd, std::string peer_address,
                                          uint32_t slot_count, uint32_t slot_size, uint64_t lease_us);
    static int poll_expired(void* arg);
    int cleanup_expired_write_rings();

    utils::simple_poller _gc;
    std::mutex _write_ring_mutex;
    std::unordered_map<uint64_t, std::shared_ptr<queue>> _write_rings;
    std::unordered_map<std::string, uint64_t> _write_ring_owners;
    std::atomic<uint64_t> _next_write_ring_id{1};
};
} // namespace msg::rdma
