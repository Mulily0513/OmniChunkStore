// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "transport/rdma/write_ring.h"
#include "runtime/utils.h"

#include <infiniband/verbs.h>
#include <google/protobuf/message_lite.h>
#include <cerrno>
#include <spdk/env.h>
#include <spdk/log.h>

namespace msg::rdma {

write_ring_registry::write_ring_registry() : _gc{spdk_get_thread()} {
    _gc.register_poller(poll_expired, this, 1000ULL * 1000ULL, "osd_write_ring_gc");
}

void write_ring_registry::stop() noexcept {
    _gc.unregister_poller();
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

    if (mr) {
        ::ibv_dereg_mr(mr);
    }
    if (data) {
        ::spdk_free(data);
    }

    data = other.data;
    mr = other.mr;
    size = other.size;
    other.data = nullptr;
    other.mr = nullptr;
    other.size = 0;
    return *this;
}

write_ring_registry::slot::~slot() noexcept {
    if (mr) {
        ::ibv_dereg_mr(mr);
    }
    if (data) {
        ::spdk_free(data);
    }
}

std::shared_ptr<write_ring_registry::queue> write_ring_registry::create_write_ring(
  ::ibv_pd* pd,
  std::string peer_address,
  const uint32_t slot_count,
  const uint32_t slot_size,
  const uint64_t lease_us) {
    auto queue = std::make_shared<write_ring_registry::queue>();
    queue->queue_id = _next_write_ring_id.fetch_add(1);
    queue->lease_us = lease_us;
    queue->slot_size = slot_size;
    queue->peer_address = std::move(peer_address);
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
    if (!queue->peer_address.empty()) {
        _write_ring_owners[queue->peer_address] = queue->queue_id;
    }
    return queue;
}

int write_ring_registry::poll_expired(void* arg) {
    auto* service = static_cast<write_ring_registry*>(arg);
    return service->cleanup_expired_write_rings();
}

int write_ring_registry::cleanup_expired_write_rings() {
    std::vector<uint64_t> expired_queue_ids{};
    auto now = std::chrono::steady_clock::now();
    {
        std::scoped_lock lk(_write_ring_mutex);
        for (auto it = _write_rings.begin(); it != _write_rings.end();) {
            if (it->second->lease_deadline > now) {
                ++it;
                continue;
            }

            if (!it->second->peer_address.empty()) {
                auto owner_it = _write_ring_owners.find(it->second->peer_address);
                if (owner_it != _write_ring_owners.end() && owner_it->second == it->first) {
                    _write_ring_owners.erase(owner_it);
                }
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

std::shared_ptr<const write_ring_registry::queue> write_ring_registry::get(const uint64_t queue_id) {
    std::scoped_lock lk(_write_ring_mutex);
    auto it = _write_rings.find(queue_id);
    if (it == _write_rings.end()) {
        return nullptr;
    }

    if (it->second->lease_deadline <= std::chrono::steady_clock::now()) {
        if (!it->second->peer_address.empty()) {
            auto owner_it = _write_ring_owners.find(it->second->peer_address);
            if (owner_it != _write_ring_owners.end() && owner_it->second == queue_id) {
                _write_ring_owners.erase(owner_it);
            }
        }
        _write_rings.erase(it);
        return nullptr;
    }

    it->second->lease_deadline =
      std::chrono::steady_clock::now() + std::chrono::microseconds(it->second->lease_us);

    return it->second;
}

std::shared_ptr<const write_ring_registry::queue> write_ring_registry::acquire(
  ::ibv_pd* pd,
  const std::string& peer_address,
  const uint32_t slot_count,
  const uint32_t slot_size,
  const uint64_t lease_us) {
    if (peer_address.empty()) {
        return create_write_ring(pd, {}, slot_count, slot_size, lease_us);
    }

    {
        std::scoped_lock lk(_write_ring_mutex);
        auto owner_it = _write_ring_owners.find(peer_address);
        if (owner_it != _write_ring_owners.end()) {
            auto queue_it = _write_rings.find(owner_it->second);
            if (queue_it != _write_rings.end()) {
                auto& queue = queue_it->second;
                if (queue->lease_deadline > std::chrono::steady_clock::now()
                    && queue->slots.size() == slot_count
                    && queue->slot_size == slot_size) {
                    queue->lease_us = lease_us;
                    queue->lease_deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(lease_us);
                    SPDK_INFOLOG(
                      msg,
                      "reuse write ring queue %lu for peer %s\n",
                      queue->queue_id,
                      peer_address.c_str());
                    return queue;
                }
            }

            if (queue_it != _write_rings.end()) {
                _write_rings.erase(queue_it);
            }
            _write_ring_owners.erase(owner_it);
        }
    }

    SPDK_INFOLOG(msg, "create write ring for peer %s\n", peer_address.c_str());
    return create_write_ring(pd, peer_address, slot_count, slot_size, lease_us);
}

int write_ring_registry::parse_slot(uint64_t queue_id, uint32_t slot_index, uint32_t size,
                                    google::protobuf::MessageLite& message) {
    auto queue = get(queue_id);
    if (!queue) return -ENOENT;
    if (slot_index >= queue->buffers().size()) return -EINVAL;

    const auto& slot = queue->buffers()[slot_index];
    if (size > slot.capacity()) return -EMSGSIZE;
    return message.ParseFromArray(slot.bytes(), size) ? 0 : -EBADMSG;
}

} // namespace msg::rdma
