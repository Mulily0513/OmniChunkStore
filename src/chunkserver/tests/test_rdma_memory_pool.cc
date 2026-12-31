// Copyright (c) 2026 OmniStore contributors. Licensed under Mulan PSL v2.
#include "transport/rdma/memory_pool.h"
#include "transport/rdma/native_payload_pool.h"
#include "transport/rdma/transport_data.h"
#include "transport/rdma/socket.h"
#include <google/protobuf/wrappers.pb.h>
#undef ibv_reg_mr

#include <cstdlib>
#include <cstring>
#include <cstdio>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

struct spdk_mempool {
    std::vector<void*> objects;
    std::vector<void*> available;
};

namespace {
size_t allocation_calls = 0;
size_t fail_allocation_call = 0;
size_t register_calls = 0;
int last_registration_access = 0;
size_t deregister_calls = 0;
bool fail_deregistration = false;
bool unexpected_dma_free = false;
size_t fail_registration_call = 0;
size_t dma_frees = 0;
size_t mempool_frees = 0;
}

extern "C" {
uint32_t spdk_env_get_first_core() { return 2; }
uint32_t spdk_env_get_next_core(uint32_t) { return SPDK_ENV_LCORE_ID_ANY; }
uint32_t spdk_env_get_socket_id(uint32_t) { return 0; }
void* spdk_zmalloc(size_t size, size_t align, uint64_t*, int, uint32_t) {
    ++allocation_calls;
    if (allocation_calls == fail_allocation_call) return nullptr;
    void* result = nullptr;
    if (posix_memalign(&result, align, size) != 0) return nullptr;
    std::memset(result, 0, size);
    return result;
}
void* spdk_malloc(size_t size, size_t align, uint64_t*, int, uint32_t) {
    void* result = nullptr;
    if (posix_memalign(&result, align, size) != 0) return nullptr;
    return result;
}
void spdk_free(void* value) {
    if (value) {
        if (unexpected_dma_free) std::_Exit(90);
        ++dma_frees;
        std::free(value);
    }
}
spdk_mempool* spdk_mempool_create(const char*, size_t count, size_t element_size, size_t, int) {
    auto* result = new spdk_mempool;
    for (size_t i = 0; i < count; ++i) {
        auto* item = ::operator new(element_size);
        result->objects.push_back(item);
        result->available.push_back(item);
    }
    return result;
}
void spdk_mempool_free(spdk_mempool* pool) {
    if (!pool) return;
    ++mempool_frees;
    for (auto* item : pool->objects) ::operator delete(item);
    delete pool;
}
void* spdk_mempool_get(spdk_mempool* pool) {
    if (!pool || pool->available.empty()) return nullptr;
    auto* item = pool->available.back();
    pool->available.pop_back();
    return item;
}
void spdk_mempool_put(spdk_mempool* pool, void* item) {
    if (pool && item) pool->available.push_back(item);
}
size_t spdk_mempool_count(const spdk_mempool* pool) {
    return pool ? pool->available.size() : 0;
}
ibv_mr* ibv_reg_mr(ibv_pd*, void* address, size_t length, int access) {
    ++register_calls;
    last_registration_access = access;
    if (register_calls == fail_registration_call) return nullptr;
    auto* result = new ibv_mr{};
    result->addr = address;
    result->length = length;
    result->lkey = static_cast<uint32_t>(register_calls);
    result->rkey = static_cast<uint32_t>(register_calls + 100);
    return result;
}
ibv_mr* ibv_reg_mr_iova2(ibv_pd*, void*, size_t, uint64_t, unsigned int) { return nullptr; }
int ibv_dereg_mr(ibv_mr* region) {
    if (fail_deregistration) return EBUSY;
    ++deregister_calls;
    delete region;
    return 0;
}
void spdk_log(spdk_log_level, const char*, int, const char*, const char*, ...) {}
}

int main() {
    {
        using namespace msg::rdma;
        auto offer = split_frame_offer;
        if (!offers_split_frame(offer.data(), offer.size()) ||
            offers_split_frame(nullptr, offer.size()) || offers_split_frame(offer.data(), offer.size() - 1)) return 1;
        ++offer.back();
        if (offers_split_frame(offer.data(), offer.size())) return 1;

        const auto wire = split_frame::encode(0x12345678, 3, 2, split_frame::max_payload_size, 0x10203040, 42);
        std::array<char, sizeof(split_frame) + 3> frame{};
        std::memcpy(frame.data(), &wire, sizeof(wire));
        const auto parsed = split_frame::decode(frame);
        if (!split_frame::identifies(frame) || !parsed || parsed->correlation != 0x12345678 ||
            parsed->metadata_size != 3 || parsed->field != 2 || parsed->payload_size != split_frame::max_payload_size ||
            parsed->remote_address != 0x10203040 || parsed->remote_key != 42 ||
            split_frame::decode(std::span{frame}.first(frame.size() - 1))) return 1;
        auto invalid = wire;
        ++invalid.version;
        std::memcpy(frame.data(), &invalid, sizeof(invalid));
        if (split_frame::decode(frame)) return 1;
        invalid = wire;
        invalid.payload_size = htobe32(split_frame::max_payload_size + 1);
        std::memcpy(frame.data(), &invalid, sizeof(invalid));
        if (split_frame::decode(frame)) return 1;
        invalid = wire;
        invalid.remote_address = htobe64(UINT64_MAX - 1);
        std::memcpy(frame.data(), &invalid, sizeof(invalid));
        if (split_frame::decode(frame)) return 1;
    }

    using pool_type = msg::rdma::memory_pool<ibv_send_wr>;
    auto* pd = reinterpret_cast<ibv_pd*>(uintptr_t{0x1000});
    for (bool fail_registration_rollback : {false, true}) {
        const auto child = fork();
        if (child < 0) return 1;
        if (child == 0) {
            try {
                if (fail_registration_rollback) {
                    fail_registration_call = 2;
                    fail_deregistration = true;
                    unexpected_dma_free = true;
                }
                pool_type pool(pd, "fail-closed", 3, 4096);
                fail_deregistration = true;
                unexpected_dma_free = true;
                pool.close();
            } catch (...) {
                std::_Exit(91);
            }
            std::_Exit(92);
        }
        int status{};
        if (waitpid(child, &status, 0) != child || !WIFEXITED(status) ||
            WEXITSTATUS(status) != EXIT_FAILURE) return 1;
    }
    {
        pool_type pool(pd, "pool", 3, 4096, 0, 0);
        auto bulk = pool.get_bulk(2);
        if (!bulk || !bulk[0] || !bulk[1] || pool.size() != 1) return 1;
        auto* third = pool.get();
        if (!third || pool.get() || pool.size() != 0) return 1;
        if (pool.free() || deregister_calls != 0) return 1;
        pool.put_bulk(std::move(bulk), 2);
        if (pool.size() != 2) return 1;
        pool.put(third);
        pool.put(third);
        if (pool.size() != 3) return 1;
        auto* reused = pool.get();
        if (!reused || reused->sge.addr == 0 || reused->sge.lkey == 0) return 1;
        pool.put(reused);
        if (!pool.free() || deregister_calls != 3 || allocation_calls != 2) return 1;
    }

    auto runtime_pool = std::make_shared<runtime::memory::dma_buffer_pool>(
        runtime::memory::dma_buffer_pool::config{
            .owner_shard = 0, .numa_node = 0, .block_size = 16384,
            .block_count = 2, .alignment = 4096, .name = "shared_rdma_payload"});
    if (!runtime_pool->init()) return 1;
    const auto registrations_before_shared = register_calls;
    {
        pool_type pool(pd, "shared", 16, 3000, 0, 0, runtime_pool);
        if (register_calls != registrations_before_shared + 1) return 1;
        if (last_registration_access != (IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ)) return 1;
        auto bulk = pool.get_bulk(6, 16384);
        if (!bulk || pool.size() != 10 || runtime_pool->stats().blocks_in_use != 1) return 1;
        auto* base = static_cast<char*>(runtime_pool->region_data());
        const auto* first = bulk[0]->payload.data();
        if (first < base || first >= base + runtime_pool->region_capacity_bytes()) return 1;
        for (size_t i = 0; i < 6; ++i) {
            if (bulk[i]->data != first + i * 3000 || bulk[i]->mr != bulk[0]->mr ||
                bulk[i]->sge.lkey != bulk[0]->sge.lkey) return 1;
        }
        pool.put(bulk[0]);
        if (runtime_pool->stats().blocks_in_use != 1) return 1;
        if (bulk[5]->sge.length != 1384 || pool.get_bulk(5, 16384)) return 1;
        pool.put_bulk(std::move(bulk), 6);
        if (pool.size() != 16 || runtime_pool->stats().blocks_in_use != 0) return 1;

        auto multi = pool.get_bulk(7, 20000);
        if (!multi || runtime_pool->stats().blocks_in_use != 2 ||
            multi[4]->payload.data() == multi[5]->payload.data() ||
            multi[5]->data != multi[5]->payload.data() ||
            runtime_pool->stats().leased_payload_bytes != 20000) return 1;
        pool.put_bulk(std::move(multi), 7);
        if (runtime_pool->stats().blocks_in_use != 0) return 1;

        // The same Runtime allocation can back both a storage lease and an
        // RDMA SGE; the network context retains a reference until completion.
        auto storage_lease = runtime_pool->allocate(1024, true);
        auto* borrowed = pool.get(storage_lease, 128, 512);
        if (!borrowed || borrowed->data != storage_lease.data() + 128 ||
            borrowed->sge.addr != reinterpret_cast<uint64_t>(storage_lease.data() + 128) ||
            borrowed->sge.length != 512 || runtime_pool->stats().blocks_in_use != 1) return 1;
        {
            ibv_pd second_pd{};
            pool_type second(&second_pd, "second-pd", 2, 2048, 0, 0, runtime_pool);
            auto* peer = second.get(storage_lease, 128, 512);
            if (!peer || peer->data != borrowed->data || peer->mr == borrowed->mr ||
                peer->sge.lkey == borrowed->sge.lkey ||
                runtime_pool->stats().blocks_in_use != 1) return 1;
            second.put(peer);
            if (!second.free()) return 1;
        }
        std::memset(borrowed->data, 0x5a, borrowed->sge.length);
        if (storage_lease.data()[128] != 0x5a || storage_lease.data()[639] != 0x5a) return 1;
        pool.put(borrowed);
        if (runtime_pool->stats().blocks_in_use != 1) return 1;
        storage_lease = {};
        if (runtime_pool->stats().blocks_in_use != 0) return 1;

        auto foreign_pool = std::make_shared<runtime::memory::dma_buffer_pool>(
            runtime::memory::dma_buffer_pool::config{
                .owner_shard = 0, .numa_node = 0, .block_size = 16384,
                .block_count = 1, .alignment = 4096, .name = "foreign_pool"});
        if (!foreign_pool->init()) return 1;
        auto foreign = foreign_pool->allocate(512);
        if (pool.get(foreign, 0, 128) || pool.get(foreign, 500, 32) ||
            pool.get(foreign, 0, 0)) return 1;
        foreign_pool->close();
        foreign_pool.reset();
        foreign = {};

        auto closed_lease = runtime_pool->allocate(512);
        if (!closed_lease) return 1;
        runtime_pool->close();
        if (pool.has_payload_capacity(128) || pool.get(std::move(closed_lease), 0, 128)) return 1;
        const auto frees_before_retry = dma_frees;
        fail_deregistration = true;
        if (pool.free() || dma_frees != frees_before_retry || pool.get() ||
            msg::rdma::shared_payload_mr_count.load() != 1) return 1;
        fail_deregistration = false;

        if (!pool.free()) return 1;
    }
    if (deregister_calls != registrations_before_shared + 2) return 1;
    runtime_pool->close();
    runtime_pool.reset();

    const auto frees_before = deregister_calls;
    allocation_calls = 0;
    register_calls = 0;
    fail_registration_call = 2;
    bool registration_failed = false;
    try {
        pool_type pool(pd, "partial-registration", 3, 4096, 0, 0);
    } catch (const std::runtime_error&) {
        registration_failed = true;
    }
    fail_registration_call = 0;
    if (!registration_failed || deregister_calls != frees_before + 1 || allocation_calls != 2)
        return 1;

    allocation_calls = 0;
    fail_allocation_call = 2;
    bool allocation_failed = false;
    try {
        pool_type pool(pd, "partial-allocation", 3, 4096, 0, 0);
    } catch (const std::runtime_error&) {
        allocation_failed = true;
    }
    fail_allocation_call = 0;
    if (!allocation_failed || allocation_calls != 2) return 1;

    {
        using msg::rdma::transport_data;
        auto dma = std::make_shared<runtime::memory::dma_buffer_pool>(
          runtime::memory::dma_buffer_pool::config{0, 0, 4 * 1024 * 1024 + 4096, 4, 4096, "rpc_payload"});
        if (!dma->init()) return 1;
        auto data = std::make_shared<pool_type>(pd, "rpc_data", 4096, 8192, 0, 0, dma);
        auto meta = std::make_shared<pool_type>(pd, "rpc_meta", 32, 1024);
        msg::rdma::memory_pool<ibv_recv_wr> recv(pd, "rpc_recv", 1, 1024);
        google::protobuf::BytesValue input, output;
        input.set_value(std::string(4 * 1024 * 1024, char(0x5a)));
        {
            auto source = std::make_shared<runtime::memory::dma_buffer>(dma->allocate(input.value().size()));
            auto occupied = dma->allocate(1);
            auto occupied2 = dma->allocate(1);
            auto occupied3 = dma->allocate(1);
            if (!*source || !occupied || !occupied2 || !occupied3) return 1;
            std::memcpy(source->data(), input.value().data(), source->size());
            auto bytes = std::make_unique<msg::rpc_payload>(msg::rpc_payload{
                1, std::shared_ptr<const char>(source, source->data()), source->size()});
            source.reset();
            transport_data waiting(2, bytes->encoded_size(), meta, data);
            if (waiting.is_ready()) return 1;
            google::protobuf::BytesValue staged;
            bytes->materialize(staged);
            bytes.reset();
            if (staged.value() != input.value() || !waiting.is_ready()) return 1;
            waiting.serialize_data(nullptr, 0, &staged);
        }
        const google::protobuf::BytesValue empty;
        {
            const auto full_pool_payload = 4 * (dma->block_size() - dma->block_size() % data->element_size());
            if (!data->has_payload_capacity(full_pool_payload, true)) return 1;
            auto first = dma->allocate(1);
            auto second = dma->allocate(1);
            auto third = dma->allocate(1);
            if (!first || !second || !third) return 1;
            transport_data pending(3, input.ByteSizeLong(), meta, data);
            if (pending.is_ready(true) || dma->available_blocks() != 1) return 1;
            if (!pending.is_ready() || dma->available_blocks() != 0) return 1;
        }
        {
            using msg::rdma::can_reserve_connection_payload_blocks;
            using msg::rdma::max_connection_payload_blocks;
            if (max_connection_payload_blocks(0) != 0 || max_connection_payload_blocks(3) != 1 ||
                max_connection_payload_blocks(4) != 1 || max_connection_payload_blocks(31) != 4 ||
                max_connection_payload_blocks(64) != 4) return 1;
            if (!can_reserve_connection_payload_blocks(0, 1, 31) ||
                !can_reserve_connection_payload_blocks(3, 1, 31) ||
                can_reserve_connection_payload_blocks(4, 1, 31) ||
                !can_reserve_connection_payload_blocks(0, 5, 31) ||
                can_reserve_connection_payload_blocks(5, 1, 31) ||
                can_reserve_connection_payload_blocks(0, 32, 31) ||
                !can_reserve_connection_payload_blocks(10, 0, 31)) return 1;
            if (data->payload_block_count() != 4) return 1;
            transport_data inlined(4, 32, meta, data);
            if (inlined.payload_blocks_required() != 0) return 1;
            transport_data small_non_inlined(5, 4096, meta, data);
            if (small_non_inlined.payload_blocks_required() != 1) return 1;
        }
        for (const size_t payload_size : {4U * 1024 * 1024, 8U * 1024 * 1024}) {
        input.set_value(std::string(payload_size, char(0x5a)));
        const auto owned = std::make_shared<const std::string>(input.value());
        const msg::rpc_payload attached{1, std::shared_ptr<const char>(owned, owned->data()), owned->size()};
        for (const auto* external : {static_cast<const msg::rpc_payload*>(nullptr), &attached}) {
            const auto payload_slots = dma->available_blocks();
            const auto metadata_contexts = meta->size();
            const auto data_contexts = data->size();
            transport_data sender(1, external ? external->encoded_size() : input.ByteSizeLong(), meta, data);
            if (dma->available_blocks() != payload_slots || meta->size() != metadata_contexts ||
                data->size() != data_contexts) return 1;
            transport_data receiver(data);
            if (!sender.is_ready() || sender.is_inlined()) return 1;
            sender.serialize_data(nullptr, 0, external ? &empty : &input, external);
            std::vector<runtime::memory::dma_buffer> held_slots;
            while (auto slot = dma->allocate(1)) held_slots.push_back(std::move(slot));
            if (held_slots.empty()) return 1;
            auto* ctx = recv.get();
            auto* first_send = sender.make_send_request([] { return 1; });
            if (!first_send || !first_send->next) return 1;
            auto* unposted_send = first_send->next;
            ibv_send_wr unrelated_send{};
            const auto send_count = sender.meatdata_capacity();
            if (msg::rdma::socket::posted_prefix(first_send, first_send, send_count) != 0 ||
                msg::rdma::socket::posted_prefix(first_send, unposted_send, send_count) != 1 ||
                msg::rdma::socket::posted_prefix(first_send, nullptr, send_count) != 0 ||
                msg::rdma::socket::posted_prefix(first_send, &unrelated_send, send_count) != 0) return 1;
            if (!sender.mark_bad_send(unposted_send) ||
                sender.make_send_request([] { return 2; }, true) != unposted_send ||
                !(unposted_send->send_flags & IBV_SEND_SIGNALED) ||
                (first_send->send_flags & IBV_SEND_SIGNALED)) return 1;
            for (unsigned attempt = 0; attempt < 3; ++attempt) {
                if (sender.meatdata_capacity() != send_count - 1 ||
                    msg::rdma::socket::posted_prefix(unposted_send, unposted_send,
                                                     sender.meatdata_capacity()) != 0 ||
                    !sender.mark_bad_send(unposted_send) ||
                    sender.make_send_request([] { return 2; }, true) != unposted_send) return 1;
            }
            for (auto* wr = first_send; wr; wr = wr->next) {
                std::memcpy(ctx->data, reinterpret_cast<const void*>(wr->sg_list->addr), 1024);
                receiver.from_net_context(ctx);
            }
            recv.put(ctx);
            const auto failures_before_probe = dma->stats().allocations_failed;
            if (!receiver.is_metadata_complete() || !receiver.fits_pool_capacity() ||
                receiver.payload_capacity_available() || receiver.is_ready() ||
                dma->stats().allocations_failed != failures_before_probe) return 1;
            held_slots.clear();
            if (!receiver.payload_capacity_available() || !receiver.is_ready()) return 1;
            size_t read_bytes = 0;
            auto* first_wr = receiver.make_read_request([] { return 2; });
            ibv_send_wr unrelated{};
            if (receiver.mark_bad_read(&unrelated) || receiver.has_partial_read()) return 1;
            for (auto* wr = first_wr; wr; wr = wr->next) {
                read_bytes += wr->sg_list->length;
                std::memcpy(reinterpret_cast<void*>(wr->sg_list->addr),
                            reinterpret_cast<const void*>(wr->wr.rdma.remote_addr), wr->sg_list->length);
                if (wr->next) {
                    if (receiver.is_rdma_read_complete() || !receiver.mark_bad_read(wr->next) ||
                        !receiver.has_partial_read() ||
                        receiver.make_read_request([] { return 3; }) != wr->next ||
                        receiver.mark_bad_read(&unrelated) ||
                        !receiver.mark_bad_read(wr->next) ||
                        receiver.make_read_request([] { return 4; }, true) != wr->next ||
                        !(wr->next->send_flags & IBV_SEND_SIGNALED) ||
                        (first_wr->send_flags & IBV_SEND_SIGNALED)) return 1;
                }
            }
            if (receiver.has_partial_read() != (payload_size > data->element_size())) return 1;
            if (read_bytes != sender.serilaized_size() || !receiver.is_rdma_read_complete() || !receiver.unserialize_data(&output) ||
                output.value() != input.value()) return 1;
        }
        }
    }

    {
        auto dma = std::make_shared<runtime::memory::dma_buffer_pool>(
            runtime::memory::dma_buffer_pool::config{0, 0, 65536, 2, 4096, "range_rdma", true});
        if (!dma->init() || dma->regions().size() != 2) return 1;
        const auto previous_deregistrations = deregister_calls;
        fail_registration_call = register_calls + 2;
        bool range_registration_failed = false;
        try {
            pool_type pool(pd, "range-rollback", 1, 4096, 0, 0, dma);
        } catch (const std::runtime_error&) {
            range_registration_failed = true;
        }
        fail_registration_call = 0;
        if (!range_registration_failed || deregister_calls != previous_deregistrations + 1 ||
            msg::rdma::shared_payload_mr_count.load() != 0) return 1;

        pool_type pool(pd, "range", 1, 4096, 0, 0, dma);
        auto range = dma->allocate_range(32768);
        if (!range || dma->owns(range) || msg::rdma::shared_payload_mr_count.load() != 2 ||
            msg::rpc_payload::from_dma(1, range, 32768, 1)) return 1;
        auto* address = range.data() + 4096;
        auto bytes = msg::rpc_payload::from_dma(1, std::move(range), 4096, 24576);
        if (!bytes || bytes->data.get() != address) return 1;
        auto* borrowed = pool.get(*bytes->dma_owner, bytes->dma_offset, bytes->size);
        if (!borrowed || borrowed->mr->addr != dma->regions()[1].data ||
            borrowed->sge.addr != reinterpret_cast<uintptr_t>(address) ||
            borrowed->sge.lkey != borrowed->mr->lkey || borrowed->sge.length != 24576) return 1;
        bytes.reset();
        if (dma->stats().blocks_in_use != 1 || pool.free()) return 1;
        pool.put(borrowed);
        auto* root = pool.get();
        if (!root || root->mr->addr != dma->region_data() || root->sge.lkey != root->mr->lkey) return 1;
        pool.put(root);
        if (dma->stats().blocks_in_use || !pool.free()) return 1;
    }

    {
        using namespace msg::rdma;
        auto registered = native_payload_pool::create(pd);
        if (!registered) return 1;
        auto slot = registered->acquire(native_payload_pool::slot_size, true);
        if (!slot) return 1;
        const auto* address = slot.get();
        *slot = 0x5a;
        const auto key = registered->remote_key(address, native_payload_pool::slot_size);
        if (!key || registered->remote_key(address + 1, native_payload_pool::slot_size)) return 1;
        auto meta = std::make_shared<pool_type>(pd, "native_shared_meta", 3, 1024);
        auto data = std::make_shared<pool_type>(pd, "native_shared_data", 1, 8192);
        std::array<std::unique_ptr<transport_data>, 3> replicas;
        google::protobuf::BytesValue body;
        request_meta prefix{};
        for (size_t idx = 0; idx != replicas.size(); ++idx) {
            auto call = std::make_unique<transport_data>(idx, request_meta_size, meta, data);
            call->set_split_source(msg::rpc_payload{1, slot, native_payload_pool::slot_size}, key);
            if (!call->is_ready()) return 1;
            call->serialize_data(&prefix, request_meta_size, &body);
            const auto* wr = call->make_send_request([idx] { return idx + 1; });
            auto frame = split_frame::decode({reinterpret_cast<const char*>(wr->sg_list->addr), wr->sg_list->length});
            if (!frame || frame->remote_address != reinterpret_cast<uint64_t>(address) || frame->remote_key != *key ||
                frame->payload_size != native_payload_pool::slot_size) return 1;
            replicas[idx] = std::move(call);
        }
        slot.reset();
        std::array<std::shared_ptr<char>, native_payload_pool::slot_count - 1> remaining;
        for (auto& held : remaining) {
            held = registered->acquire(1, false);
            if (!held || held.get() == address) return 1;
        }
        replicas[0].reset();
        replicas[1].reset();
        if (registered->acquire(1, true) || *address != 0x5a) return 1;
        replicas[2].reset();
        if (registered->acquire(1, false)) return 1;
        auto recycled = registered->acquire(1, true);
        if (!recycled || recycled.get() != address) return 1;
        registered->deregister();
        registered.reset();
        if (*recycled != 0x5a) return 1;
    }

    {
        using msg::rdma::split_frame;
        using msg::rdma::transport_data;
        auto dma = std::make_shared<runtime::memory::dma_buffer_pool>(
            runtime::memory::dma_buffer_pool::config{0, 0, 4 * 1024 * 1024 + 4096, 1, 4096, "split_rdma", true});
        if (!dma->init()) return 1;
        auto source_pool = std::make_shared<pool_type>(pd, "split_source", 1, 8192, 0, 0, dma);
        auto meta = std::make_shared<pool_type>(pd, "split_metadata", 1, 1024);
        auto destination = std::make_shared<pool_type>(pd, "split_destination", 512, 8192);
        for (const auto logical_size : {24579u, split_frame::max_payload_size}) {
            const size_t skip = logical_size < split_frame::max_payload_size ? 221 : 0;
            auto payload = dma->allocate_range(logical_size + skip);
            if (!payload) return 1;
            auto* address = payload.data() + skip;
            std::memset(address, 0x5a, logical_size);
            google::protobuf::BytesValue metadata, output;
            {
                transport_data sender(19, 0, meta, source_pool);
                auto bytes = msg::rpc_payload::from_dma(1, std::move(payload), skip, logical_size);
                if (!bytes) return 1;
                sender.set_split_source(std::move(*bytes));
                if (!sender.is_ready()) return 1;
                sender.serialize_data(nullptr, 0, &metadata);
                auto* send = sender.make_send_request([] { return 1; });
                const std::span<const char> wire{reinterpret_cast<const char*>(send->sg_list->addr),
                                                   send->sg_list->length};
                const auto frame = split_frame::decode(wire);
                if (!frame || send->next || frame->remote_address != reinterpret_cast<uint64_t>(address) ||
                    frame->payload_size != logical_size || dma->stats().blocks_in_use != 1) return 1;

                transport_data receiver(destination);
                receiver.set_split_destination(*frame, wire.subspan(sizeof(split_frame)));
                if (!receiver.is_ready()) return 1;
                uint64_t id = 0;
                auto* read = receiver.make_read_request([&id] { return ++id; });
                if (!read->next || !receiver.mark_bad_read(read->next) ||
                    receiver.make_read_request([] { return 0; }) != read->next) return 1;
                size_t copied = 0;
                for (auto* wr = read; wr; wr = wr->next) {
                    if (wr->wr.rdma.remote_addr != frame->remote_address + copied ||
                        wr->wr.rdma.rkey != frame->remote_key ||
                        (!wr->next && (!(wr->send_flags & IBV_SEND_SIGNALED) ||
                                       wr->wr_id != receiver.split_read_wr_id()))) return 1;
                    std::memcpy(reinterpret_cast<void*>(wr->sg_list->addr),
                                reinterpret_cast<const void*>(wr->wr.rdma.remote_addr), wr->sg_list->length);
                    copied += wr->sg_list->length;
                }
                if (copied != logical_size || receiver.is_rdma_read_complete() || receiver.unserialize_data(&output))
                    return 1;
                receiver.complete_split_read();
                if (!receiver.is_rdma_read_complete() || !receiver.unserialize_data(&output) ||
                    output.value() != std::string(logical_size, 0x5a) || dma->stats().blocks_in_use != 1) return 1;
                auto slot = std::shared_ptr<char>(new char[logical_size], std::default_delete<char[]>());
                auto* slot_address = slot.get();
                transport_data contiguous(destination);
                contiguous.set_split_destination(*frame, wire.subspan(sizeof(split_frame)));
                contiguous.set_native_read_destination(std::move(slot), 123);
                if (!contiguous.is_ready()) return 1;
                auto* single = contiguous.make_read_request([&id] { return ++id; });
                if (single->next || single->sg_list->addr != reinterpret_cast<uint64_t>(slot_address) ||
                    single->sg_list->length != logical_size || single->sg_list->lkey != 123 ||
                    !(single->send_flags & IBV_SEND_SIGNALED) || !contiguous.mark_bad_read(single)) return 1;
                std::memcpy(slot_address, address, logical_size);
                msg::rpc_controller controller;
                if (contiguous.unserialize_data(&output, 0, &controller)) return 1;
                contiguous.complete_split_read();
                if (!contiguous.unserialize_data(&output, 0, &controller) || !output.value().empty()) return 1;
                auto lease = controller.take_response_bytes();
                if (!lease || lease->data.get() != slot_address || lease->size != logical_size ||
                    std::memcmp(lease->data.get(), address, logical_size)) return 1;
            }
            if (dma->stats().blocks_in_use) return 1;
            auto* recycled = meta->get();
            if (!recycled || recycled->sge.length != meta->element_size()) return 1;
            meta->put(recycled);
        }
    }

    {
        using namespace msg::rdma;
        auto dma = std::make_shared<runtime::memory::dma_buffer_pool>(
            runtime::memory::dma_buffer_pool::config{0, 0, 4 * 1024 * 1024 + 4096, 1, 4096, "split_write"});
        if (!dma->init()) return 1;
        auto destination = std::make_shared<pool_type>(pd, "split-write", 2, 8192, 0, 0, dma);
        const auto metadata = make_request_meta("rpc_service_osd", "process_native_chunk", 0);
        const size_t logical_size = split_frame::max_payload_size - 3;
        std::optional<msg::rpc_payload> payload;
        uint64_t address{};
        {
            transport_data receiver(destination);
            receiver.set_split_destination(split_frame{.field = 1, .payload_size = static_cast<uint32_t>(logical_size),
                .remote_key = 11, .remote_address = 0x2000},
                {reinterpret_cast<const char*>(&metadata), request_meta_size}, true);
            auto held = dma->allocate(1);
            if (!held || !receiver.fits_pool_capacity() || receiver.is_ready()) return 1;
            held = {};
            if (!receiver.is_ready() || receiver.split_request_payload()) return 1;
            auto* read = receiver.make_read_request([] { return 52; });
            address = read->sg_list->addr;
            if (!address || address % 4096 || read->next || read->sg_list->length != logical_size ||
                !(read->send_flags & IBV_SEND_SIGNALED) || receiver.read_request_meta().data_size != 0) return 1;
            std::memset(reinterpret_cast<void*>(address), 0x5a, logical_size);
            receiver.complete_split_read();
            payload = receiver.split_request_payload();
            google::protobuf::BytesValue request;
            if (!receiver.unserialize_data(&request, request_meta_size) || !request.value().empty()) return 1;
        }
        if (!payload || payload->data.get() != reinterpret_cast<const char*>(address) ||
            payload->size != logical_size || !payload->dma_owner || dma->available_blocks() != 0) return 1;
        payload.reset();
        if (dma->available_blocks() != 1) return 1;
    }

    const auto previous_allocations = allocation_calls;
    const auto previous_frees = dma_frees;
    const auto previous_registrations = register_calls;
    const auto previous_deregistrations = deregister_calls;
    {
        pool_type heap_pool(pd, "native", 2, 4096, 0, SPDK_ENV_SOCKET_ID_ANY,
                            {}, msg::rdma::memory_backend::registered_heap);
    }
    if (allocation_calls != previous_allocations || dma_frees != previous_frees ||
        register_calls != previous_registrations + 2 ||
        deregister_calls != previous_deregistrations + 2) return 1;

    if (msg::rdma::shared_payload_mr_count.load() != 0) return 1;
    std::puts("RDMA pool ownership, shared Runtime DMA registration, bulk reuse and failure cleanup passed");
    return 0;
}
