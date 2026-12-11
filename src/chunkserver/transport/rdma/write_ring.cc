// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/rdma/write_ring.h"
#include "runtime/utils.h"
#include "transport/rdma/controller.h"

#include <infiniband/verbs.h>
#include <google/protobuf/message_lite.h>
#include <cerrno>
#include <climits>
#include <cstdlib>
#include <new>
#include <spdk/env.h>
#include <spdk/log.h>

namespace msg::rdma {

write_ring_registry::write_ring_registry() : _write_ring_gc_poller{spdk_get_thread()} {
    _write_ring_gc_poller.register_poller(write_ring_gc_poller, this, 1000ULL * 1000ULL, "write_ring_gc_poller");
}

void write_ring_registry::stop() noexcept {
    _write_ring_gc_poller.unregister_poller();
    std::scoped_lock lock(_write_ring_mutex);
    _write_ring_owners.clear();
    _write_rings.clear();
}

uint64_t write_ring_registry::slot::remote_address() const noexcept {
    return reinterpret_cast<uint64_t>(mr->addr);
}

uint32_t write_ring_registry::slot::remote_key() const noexcept {
    return mr->rkey;
}

write_ring_registry::slot::slot(slot&& other) noexcept
  : data(other.data)
  , mr(other.mr)
  , size(other.size) {
    other.data = nullptr;
    other.mr = nullptr;
    other.size = 0;
}

auto write_ring_registry::slot::operator=(slot&& other) noexcept -> slot& {
    if (this == &other) {
        return *this;
    }

    release();

    data = other.data;
    mr = other.mr;
    size = other.size;
    other.data = nullptr;
    other.mr = nullptr;
    other.size = 0;
    return *this;
}

write_ring_registry::slot::~slot() noexcept { release(); }

void write_ring_registry::slot::release() noexcept {
    if (mr && ::ibv_dereg_mr(mr) != 0) {
        SPDK_ERRLOG("Cannot deregister RDMA write-ring slot before DMA release\n");
        std::_Exit(EXIT_FAILURE);
    }
    if (data) ::spdk_free(data);
}

std::shared_ptr<write_ring_registry::queue> write_ring_registry::create_write_ring(
  ::ibv_pd* pd,
  const std::shared_ptr<void>& connection,
  const uint32_t slot_count,
  const uint32_t slot_size,
  const uint64_t lease_us) {
    auto queue = std::make_shared<write_ring_registry::queue>();
    queue->queue_id = _next_write_ring_id.fetch_add(1);
    queue->lease_us = lease_us;
    queue->slot_size = slot_size;
    queue->connection = connection;
    queue->owner = connection.get();
    queue->pd = pd;
    queue->lease_deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(lease_us);
    queue->slots.reserve(slot_count);

    for (uint32_t i = 0; i < slot_count; ++i) {
        auto alloc_size = utils::align_up<uint64_t>(slot_size, 4096);
        auto* data = ::spdk_zmalloc(
          alloc_size, 0x1000, nullptr, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA);
        if (!data) {
            return nullptr;
        }

        auto* mr = ::ibv_reg_mr(
          pd,
          data,
          alloc_size,
          IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
        if (!mr) {
            ::spdk_free(data);
            return nullptr;
        }

        slot entry;
        entry.data = data;
        entry.mr = mr;
        entry.size = slot_size;
        queue->slots.push_back(std::move(entry));
    }

    std::scoped_lock lk(_write_ring_mutex);
    _write_rings.emplace(queue->queue_id, queue);
    _write_ring_owners[queue->owner] = queue->queue_id;
    return queue;
}

int write_ring_registry::write_ring_gc_poller(void* arg) {
    auto* service = static_cast<write_ring_registry*>(arg);
    return service->cleanup_expired_write_rings();
}

int write_ring_registry::cleanup_expired_write_rings() {
    std::vector<uint64_t> expired_queue_ids{};
    auto now = std::chrono::steady_clock::now();
    {
        std::scoped_lock lk(_write_ring_mutex);
        for (auto it = _write_rings.begin(); it != _write_rings.end();) {
            if (it->second->lease_deadline > now && !it->second->connection.expired()) {
                ++it;
                continue;
            }

            auto owner = _write_ring_owners.find(it->second->owner);
            if (owner != _write_ring_owners.end() && owner->second == it->first) {
                _write_ring_owners.erase(owner);
            }

            expired_queue_ids.push_back(it->first);
            it = _write_rings.erase(it);
        }
    }

    for (auto queue_id : expired_queue_ids) {
        SPDK_NOTICELOG("destroy expired write ring queue %lu\n", queue_id);
    }

    return expired_queue_ids.empty() ? SPDK_POLLER_IDLE : SPDK_POLLER_BUSY;
}

std::shared_ptr<const write_ring_registry::queue> write_ring_registry::get(
  uint64_t queue_id, ibv_pd* pd, const std::shared_ptr<void>& connection,
  uint32_t slot_index, uint32_t size, int& rc) {
    std::scoped_lock lock(_write_ring_mutex);
    const auto it = _write_rings.find(queue_id);
    const auto now = std::chrono::steady_clock::now();
    rc = -ENOENT;
    if (it == _write_rings.end() || it->second->pd != pd ||
        it->second->connection.lock() != connection || it->second->lease_deadline <= now) return {};

    auto& queue = *it->second;
    rc = -EINVAL;
    if (slot_index >= queue.slots.size()) return {};
    rc = -EMSGSIZE;
    if (size > queue.slots[slot_index].capacity()) return {};
    queue.lease_deadline = now + std::chrono::microseconds(queue.lease_us);
    rc = 0;
    return it->second;
}

std::shared_ptr<const write_ring_registry::queue> write_ring_registry::acquire(
  ::ibv_pd* pd,
  const std::shared_ptr<void>& connection,
  const uint32_t slot_count,
  const uint32_t slot_size,
  const uint64_t lease_us) {
    {
        std::scoped_lock lk(_write_ring_mutex);
        auto owner_it = _write_ring_owners.find(connection.get());
        if (owner_it != _write_ring_owners.end()) {
            auto queue_it = _write_rings.find(owner_it->second);
            if (queue_it != _write_rings.end()) {
                auto& queue = queue_it->second;
                if (queue->pd == pd && queue->connection.lock() == connection
                    && queue->lease_deadline > std::chrono::steady_clock::now()
                    && queue->slots.size() == slot_count
                    && queue->slot_size == slot_size) {
                    queue->lease_us = lease_us;
                    queue->lease_deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(lease_us);
                    SPDK_INFOLOG(
                      msg,
                      "reuse write ring queue %lu\n", queue->queue_id);
                    return queue;
                }
            }

            if (queue_it != _write_rings.end()) {
                _write_rings.erase(queue_it);
            }
            _write_ring_owners.erase(owner_it);
        }
    }

    return create_write_ring(pd, connection, slot_count, slot_size, lease_us);
}

std::shared_ptr<const write_ring_registry::queue> write_ring_registry::acquire(
  google::protobuf::RpcController* controller, uint32_t count, uint32_t size, uint64_t lease, int& rc) {
    const auto* rdma = dynamic_cast<rpc_controller*>(controller);
    const auto connection = rdma ? rdma->connection() : nullptr;
    if (!connection || !rdma->pd() || !count || !size || size > INT_MAX ||
        lease > static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::time_point::max() - std::chrono::steady_clock::now()).count())) {
        rc = -EINVAL;
        return {};
    }
    try {
        auto queue = acquire(rdma->pd(), connection, count, size, lease);
        rc = queue ? 0 : -ENOMEM;
        return queue;
    } catch (const std::bad_alloc&) {
        rc = -ENOMEM;
        return {};
    }
}

int write_ring_registry::parse_slot(google::protobuf::RpcController* controller, uint64_t queue_id,
                                    uint32_t slot_index, uint32_t size, google::protobuf::MessageLite& message) {
    const auto* rdma = dynamic_cast<rpc_controller*>(controller);
    const auto connection = rdma ? rdma->connection() : nullptr;
    if (!connection || !rdma->pd()) return -EINVAL;
    int rc{};
    auto queue = get(queue_id, rdma->pd(), connection, slot_index, size, rc);
    if (!queue) return rc;
    const auto& slot = queue->buffers()[slot_index];
    return message.ParseFromArray(slot.bytes(), size) ? 0 : -EBADMSG;
}

} // namespace msg::rdma
