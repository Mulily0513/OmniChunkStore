#include "pg.h"
#include "erasure.h"
#include "runtime/observability/io_metrics.h"
#include "transport/rpc/connect_cache.h"
#include "transport/rpc/rpc_controller.h"
#include <algorithm>
#include <array>
#include <chrono>

namespace immutable {
namespace {
using request = osd::native_chunk_request;
using repair_clock = std::chrono::steady_clock;

void observe_repair_completed(bool erasure, repair_clock::time_point start, uint64_t bytes, int rc) {
    if (start == repair_clock::time_point{}) return;
    observability::end_repair(erasure, rc, bytes);
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(repair_clock::now() - start);
    observability::observe_stage("immutable_repair", erasure ? "erasure" : "quorum", elapsed.count(), rc);
}

struct repair_rpc : google::protobuf::Closure {
    using reply_complete = std::function<void(int, repair_rpc&)>;

    repair_rpc(std::shared_ptr<google::protobuf::RpcChannel> channel, request input, completion complete)
      : repair_rpc(std::move(channel), std::move(input), [complete = std::move(complete)](int rc, repair_rpc&) { complete(rc); }) {}

    repair_rpc(std::shared_ptr<google::protobuf::RpcChannel> channel, request input, reply_complete complete)
      : channel(std::move(channel)), input(std::move(input)), complete(std::move(complete)) {}

    void start() {
        osd::rpc_service_osd_Stub service(channel.get());
        service.process_native_chunk(&controller, &input, &output, this);
    }

    void Run() override {
        std::unique_ptr<repair_rpc> hold(this);
        complete(controller.Failed() ? -EIO : output.state(), *this);
    }

    std::shared_ptr<google::protobuf::RpcChannel> channel;
    request input;
    reply_complete complete;
    msg::rpc_controller controller;
    osd::native_chunk_reply output;
};
}

struct pg::ec_repair : std::enable_shared_from_this<pg::ec_repair> {
    std::shared_ptr<pg> owner;
    repair_channels channels;
    request probe;
    completion done;
    osd::immutable_record anchor;
    std::array<uint32_t, erasure::max_slots> slots{};
    std::array<std::string, erasure::max_slots> inputs;
    uint32_t target{};
    uint32_t cursor{};
    uint32_t count{};
    repair_clock::time_point started{};
    uint32_t repair_bytes{};

    void finish(int rc) {
        observe_repair_completed(true, started, repair_bytes, rc);
        owner->_repair_active = false;
        done(rc);
        owner->finish_stop();
    }

    bool active() const {
        return !owner->fenced() && owner->_committed.contains(probe.chunk_id());
    }

    void start() {
        auto self = shared_from_this();
        (new repair_rpc(channels[target], probe, [self](int rc) {
            if (rc != -ENOENT && rc != -EILSEQ) return self->finish(rc);
            self->started = repair_clock::now();
            observability::begin_repair(true, rc == -EILSEQ);
            if (!self->active()) return self->finish(-EAGAIN);
            self->owner->read_repair_source(self->probe.chunk_id(),
              [self](int result, osd::immutable_record record, dma_buffer payload) {
                  if (result) return self->finish(result);
                  self->anchor = std::move(record);
                  self->slots[0] = self->owner->_fragment_slot;
                  if (self->anchor.size()) self->inputs[0].assign(payload.data(), self->anchor.size());
                  payload = {};
                  self->count = 1;
                  self->collect();
              });
        }))->start();
    }

    void collect() {
        if (!active()) return finish(-EAGAIN);
        if (count == owner->_config.erasure().data()) return write();
        while (cursor < channels.size()) {
            const auto slot = cursor++;
            if (slot == owner->_fragment_slot || slot == target || !channels[slot]) continue;
            auto input = probe;
            input.set_target_osd(owner->members()[slot]);
            input.set_operation(request::READ);
            input.set_length(anchor.size());
            auto* rpc = new repair_rpc(channels[slot], std::move(input),
              [self = shared_from_this(), slot](int rc, repair_rpc& call) {
                  if (!rc && call.output.has_fragment()) {
                      const auto& remote = call.output.fragment();
                      const auto& local = self->anchor.fragment();
                      auto bytes = call.controller.take_response_bytes();
                      const auto payload_size = bytes ? bytes->size : call.output.data().size();
                      if (remote.slot() == slot && remote.layout_version() == local.layout_version() &&
                          remote.original_size() == local.original_size() && remote.content_id() == local.content_id() &&
                          call.output.attempt_id() == self->anchor.attempt_id() &&
                          call.output.size() == self->anchor.size() && payload_size == self->anchor.size() &&
                          (!bytes || (bytes->field_number == osd::native_chunk_reply::kDataFieldNumber && call.output.data().empty()))) {
                          self->slots[self->count] = slot;
                          auto& stored = self->inputs[self->count++];
                          if (bytes) stored.assign(bytes->data.get(), bytes->size);
                          else stored.swap(*call.output.mutable_data());
                      }
                      bytes.reset();
                  }
                  self->collect();
              });
            rpc->start();
            return;
        }
        finish(-EAGAIN);
    }

    void write() {
        const auto& layout = owner->_config.erasure();
        std::array<std::string_view, erasure::max_slots> views{};
        for (uint32_t index = 0; index < count; ++index) views[index] = inputs[index];
        const auto size = anchor.size();
        repair_bytes = size;
        auto payload = size ? owner->_payload_pool->allocate_range(size) : dma_buffer{};
        if (size && !payload) return finish(-EBUSY);
        const auto output = size ? std::span(payload.data(), size) : std::span<char>{};
        const auto rc = erasure::reconstruct_verified(layout.data(), layout.parity(), std::span(slots).first(count),
            std::span(views).first(count), target, output, anchor.fragment().original_size(), anchor.fragment().content_id());
        if (rc) return finish(rc);
        auto request = probe;
        request.set_operation(osd::native_chunk_request::REPAIR);
        if (!anchor.attempt_id().empty()) {
            request.set_operation(osd::native_chunk_request::OWNED_REPAIR);
            request.set_attempt_id(anchor.attempt_id());
        }
        request.clear_ec_access_version();
        request.set_length(size);
        request.set_crc32c_le(size ? checksum::encode(std::string_view(payload.data(), size)) : std::string{});
        *request.mutable_fragment() = anchor.fragment();
        request.mutable_fragment()->set_slot(target);
        if (anchor.state() == osd::immutable_record::MIGRATED) request.set_migration_proof(owner->_migration_proof);
        request.mutable_prepared_osds()->Swap(anchor.mutable_prepared_osds());
        auto call = std::make_unique<repair_rpc>(channels[target], std::move(request),
            [self = shared_from_this()](int result) { self->finish(result); });
        if (size) {
            auto bytes = msg::rpc_payload::from_dma(osd::native_chunk_request::kDataFieldNumber, std::move(payload), 0, size);
            if (!bytes || !call->controller.attach_payload(msg::rpc_controller::direction::request,
                                                          call->input, std::move(*bytes))) return finish(-EIO);
        }
        call.release()->start();
    }
};

bool pg::repair_step(connect_cache& cache, uint64_t pool, uint64_t pg_id, completion done) {
    if (_repair_active) return false;
    const auto candidate = next_repair_candidate(_repair_after);
    if (!candidate) {
        _repair_after = 0;
        _repair_candidate = 0;
        _repair_member = 0;
        return false;
    }
    if (_repair_candidate != *candidate) {
        _repair_candidate = *candidate;
        _repair_member = 0;
    }
    while (_repair_member < members().size()) {
        const auto slot = _repair_member++;
        const int peer = members()[slot];
        if (peer == _node) continue;
        if (auto channel = cache.get_connect(_shard, peer)) {
            if (erasure()) {
                repair_channels channels(members().size());
                for (int source = 0; source < members().size(); ++source) {
                    if (source != slot && members()[source] != _node) channels[source] = cache.get_connect(_shard, members()[source]);
                }
                channels[slot] = std::move(channel);
                repair_ec_peer(std::move(channels), pool, pg_id, *candidate, slot, std::move(done));
            } else repair_peer(std::move(channel), pool, pg_id, *candidate, peer, std::move(done));
            return true;
        }
    }
    _repair_after = *candidate;
    _repair_member = 0;
    return false;
}

void pg::repair_ec_peer(repair_channels channels, uint64_t pool, uint64_t pg_id, ChunkID id, uint32_t slot, completion done) {
    if (fenced() || _repair_active) return done(-EAGAIN);
    if (!erasure() || channels.size() != static_cast<size_t>(members().size()) || slot >= channels.size() ||
        slot == _fragment_slot || !channels[slot]) return done(-EINVAL);
    if (!_committed.contains(id)) return done(-ENOENT);
    auto job = std::make_shared<ec_repair>();
    job->owner = shared_from_this();
    job->channels = std::move(channels);
    job->target = slot;
    job->done = std::move(done);
    job->probe.set_operation(request::VERIFY_FRAGMENT);
    job->probe.set_ec_access_version(_config.erasure().version());
    job->probe.set_pool_id(pool);
    job->probe.set_pg_id(pg_id);
    job->probe.set_epoch(_config.epoch());
    job->probe.set_chunk_id(id);
    job->probe.set_target_osd(members()[slot]);
    _repair_active = true;
    job->start();
}

void pg::repair_peer(std::shared_ptr<google::protobuf::RpcChannel> channel, uint64_t pool, uint64_t pg_id,
                     ChunkID id, int peer, completion done) {
    if (fenced() || _repair_active) return done(-EAGAIN);
    if (!channel || peer == _node || erasure() || !repairs() ||
        std::find(members().begin(), members().end(), peer) == members().end())
        return done(-EINVAL);
    if (!_committed.contains(id)) return done(-ENOENT);

    _repair_active = true;
    auto finish = [self = shared_from_this(), done = std::move(done)](int rc) {
        self->_repair_active = false;
        done(rc);
        self->finish_stop();
    };
    request probe;
    probe.set_operation(activated() ? request::VERIFY_FRAGMENT : request::STAT);
    probe.set_pool_id(pool);
    probe.set_pg_id(pg_id);
    probe.set_epoch(_config.epoch());
    probe.set_chunk_id(id);
    probe.set_target_osd(peer);
    auto* stat = new repair_rpc(channel, probe,
      [self = shared_from_this(), channel, probe, finish = std::move(finish)](int rc) mutable {
          if (rc != -ENOENT && !(self->activated() && rc == -EILSEQ)) return finish(rc);
          observability::begin_repair(false, rc == -EILSEQ);
          self->read_repair_source(probe.chunk_id(),
            [self, channel, probe, done = std::move(finish), started = repair_clock::now()]
            (int result, osd::immutable_record value, dma_buffer payload) mutable {
                auto finish = [done = std::move(done), started, bytes = value.size()](int rc) {
                    observe_repair_completed(false, started, bytes, rc);
                    done(rc);
                };
                if (result) return finish(result);
                if (self->fenced() || !self->_committed.contains(probe.chunk_id())) return finish(-EAGAIN);
                probe.set_operation(request::REPAIR);
                if (!value.attempt_id().empty()) {
                    probe.set_operation(request::OWNED_REPAIR);
                    probe.set_attempt_id(value.attempt_id());
                }
                probe.set_length(value.size());
                probe.set_crc32c_le(std::move(*value.mutable_crc32c_le()));
                if (value.state() == osd::immutable_record::MIGRATED) probe.set_migration_proof(self->_migration_proof);
                probe.mutable_prepared_osds()->Swap(value.mutable_prepared_osds());
                auto rpc = std::make_unique<repair_rpc>(channel, std::move(probe), std::move(finish));
                if (value.size()) {
                    auto bytes = msg::rpc_payload::from_dma(request::kDataFieldNumber, std::move(payload), 0, value.size());
                    if (!bytes || !rpc->controller.attach_payload(msg::rpc_controller::direction::request,
                                                                  rpc->input, std::move(*bytes)))
                        return rpc->complete(-EIO, *rpc);
                }
                rpc.release()->start();
            });
      });
    stat->start();
}
}
