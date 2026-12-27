#include "service/controlplane/controlplane.h"
#include "service/controlplane/pg_lifecycle.h"
#include "runtime/core_sharded.h"

#include <algorithm>
#include <charconv>
#include <unistd.h>

void controlplane::load_pgs() {
    for (auto& recovered : _pm->take_recovered_pgs()) {
        for (auto& [pool, entries] : recovered) {
            _pools.try_emplace(pool);
            for (auto& entry : entries) {
                _observed_pgs[{pool, entry.pg_id}].local = std::move(entry);
                ++_observation_generation;
            }
        }
    }
}

int controlplane::publish_inventory(const std::string& address,
                                    const std::map<uint32_t, pg::core_shard_map>& ports,
                                    const std::string& host) {
    char hostname[256]{};
    if (host.empty() && ::gethostname(hostname, sizeof(hostname)) != 0) return -errno;
    _inventory.set_host(host.empty() ? hostname : host);
    _inventory.set_data_address(address);
    for (const auto& [shard, endpoint] : ports) {
        auto& published = (*_inventory.mutable_endpoints())[shard];
        published.set_coreid(endpoint.core_id);
        published.set_port(endpoint.port);
        for (const auto& address : endpoint.endpoints) {
            auto* typed = published.add_endpoints();
            typed->set_transport(address.transport == msg::transport_type::tcp ?
              msg::ENDPOINT_TRANSPORT_TCP : msg::ENDPOINT_TRANSPORT_RDMA);
            typed->set_address(address.address);
            typed->set_port(address.port);
        }
    }
    _booted = true;
    SPDK_NOTICELOG("osd %d is booted\n", _id);
    return 0;
}

void controlplane::notify_leader(pg_leader_elected event, callback done) {
    post([this, self = shared_from_this(), event = std::move(event), done = std::move(done)]() mutable {
        if (!_quiescing) {
            _observed_pgs[{event.pool_id, event.pg_id}].leader = std::move(event);
            ++_observation_generation;
        }
        if (done) done(_quiescing ? -ESHUTDOWN : 0);
    });
}

void controlplane::notify_membership(pg_membership_changed event, pg_event_handlers::acknowledge ack) {
    post([weak = weak_from_this(), event = std::move(event), ack = std::move(ack)]() mutable {
        auto owner = weak.lock();
        if (!owner || owner->_quiescing || event.result || !event.committed_index) {
            if (ack) ack(false);
            return;
        }
        const auto key = std::pair{event.pool_id, event.pg_id};
        auto& pending = owner->_observed_pgs[key].membership;
        if (pending) {
            if (pending->committed.committed_index >= event.committed_index) {
                if (ack) ack(false);
                return;
            }
            if (pending->acknowledge) pending->acknowledge(false);
        }
        pending = membership_observation{std::move(event), std::move(ack)};
        ++owner->_observation_generation;
    });
}

void controlplane::forget_observed_leader(uint64_t pool, uint64_t pg) {
    auto observed = _observed_pgs.find({pool, pg});
    if (observed == _observed_pgs.end() || !observed->second.leader) return;
    observed->second.leader.reset();
    if (!observed->second.local && !observed->second.membership &&
        !observed->second.frozen_shard && !observed->second.target_completion && !observed->second.deleting)
        _observed_pgs.erase(observed);
    ++_observation_generation;
}

void controlplane::acknowledge_membership(const msg::GetPgMapResponse& map) {
    const auto complete = [this](auto it, bool confirmed) {
        auto done = std::move(it->second.membership->acknowledge);
        it->second.membership.reset();
        if (!it->second.local && !it->second.leader && !it->second.frozen_shard &&
            !it->second.target_completion && !it->second.deleting)
            _observed_pgs.erase(it);
        ++_observation_generation;
        if (done) done(confirmed);
    };
    for (auto it = _observed_pgs.begin(); it != _observed_pgs.end();) {
        const auto pending = it++;
        if (pending->second.membership && !map.pgs().contains(pending->first.first) &&
            !map.errorcode().contains(pending->first.first)) complete(pending, false);
    }
    for (const auto& [pool, entries] : map.pgs()) {
        for (const auto& pg : entries.pi()) {
            const auto key = std::pair<uint64_t, uint64_t>{pool, pg.pgid()};
            auto pending = _observed_pgs.find(key);
            if (pending == _observed_pgs.end() || !pending->second.membership) continue;
            const auto& proof = pending->second.membership->committed;
            if (pg.confirmed_membership_index() < proof.committed_index) continue;
            if (pg.confirmed_membership_index() > proof.committed_index) {
                complete(pending, false);
                continue;
            }
            if (pg.osdid_size() == static_cast<int>(proof.members.size()) &&
                std::is_permutation(pg.osdid().begin(), pg.osdid().end(), proof.members.begin()))
                complete(pending, true);
        }
    }
}

std::shared_ptr<const pg_event_handlers> controlplane::events() {
    auto handlers = std::make_shared<pg_event_handlers>();
    handlers->leader_elected = [weak = weak_from_this()](pg_leader_elected event) {
        if (auto self = weak.lock()) self->notify_leader(std::move(event));
    };
    handlers->leadership_lost = [weak = weak_from_this()](uint64_t pool, uint64_t pg) {
        if (auto self = weak.lock()) self->post([weak, pool, pg] {
            if (auto owner = weak.lock()) owner->forget_observed_leader(pool, pg);
        });
    };
    handlers->membership_changed = [weak = weak_from_this()](
        pg_membership_changed event, pg_event_handlers::acknowledge ack) {
        if (auto self = weak.lock()) self->notify_membership(std::move(event), std::move(ack));
        else if (ack) ack(false);
    };
    handlers->immutable_frozen = [weak = weak_from_this()](uint64_t pool, uint64_t pg, uint32_t shard) {
        if (auto self = weak.lock()) self->post([weak, pool, pg, shard] {
            if (auto owner = weak.lock(); owner && !owner->_quiescing) {
                owner->_observed_pgs[{pool, pg}].frozen_shard = shard;
                ++owner->_observation_generation;
            }
        });
    };
    handlers->target_completed = [weak = weak_from_this()](immutable_target_completed event) {
        if (auto self = weak.lock()) self->post([weak, event = std::move(event)]() mutable {
            auto owner = weak.lock();
            if (!owner || owner->_quiescing) return;
            const auto pool = owner->_pools.find(event.pool_id);
            if (pool == owner->_pools.end() || pool->second.removed) return;
            auto& completion = owner->_observed_pgs[{event.pool_id, event.pg_id}].target_completion;
            if (completion && (completion->epoch > event.epoch ||
                (completion->epoch == event.epoch && (completion->activated || !event.activated)))) return;
            completion = std::move(event);
            ++owner->_observation_generation;
        });
    };
    handlers->recovered_membership = [weak = weak_from_this()](pg_membership_changed event) {
        if (auto self = weak.lock()) self->notify_membership(std::move(event), {});
    };
    return handlers;
}

grpc::Status controlplane::get_management_info(const msg::OSDInfoRequest&, msg::OSDInfoReply& reply) {
    reply = _inventory;
    return grpc::Status::OK;
}

namespace {
int64_t management_clock_ms() noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}
}

grpc::Status controlplane::get_management_status(const msg::OSDStatusRequest& request, msg::OSDStatusReply& reply) {
    reply.set_startup_id(_inventory.startup_id());
    reply.set_osd_id(_id);
    reply.set_applied_config_revision(_config_state.applied());
    reply.set_applied_revision(_applied_desired_revision);
    if (_config_state.received() >= 0) {
        auto* config = reply.mutable_config_status();
        config->set_instance("osd." + std::to_string(_id));
        config->set_received_revision(_config_state.received());
        config->set_applied_revision(_config_state.applied());
        const auto& effective = _config_state.effective();
        config->mutable_effective()->insert(effective.begin(), effective.end());
        for (const auto& key : _config_state.pending()) config->add_restart_required(key);
    }
    bool ready = _booted && !_quiescing;
    const auto now = management_clock_ms();
    observability::client_io_counters cumulative;
    for (uint32_t shard = 0; shard < _management_shards.size(); ++shard) {
        const auto& observation = *_management_shards[shard];
        auto* status = reply.add_shards();
        status->set_shard_id(shard);
        const std::lock_guard lock(observation.sample_mutex);
        status->set_progress(observation.progress);
        const auto last = observation.last_progress_ms;
        cumulative.read_ios += observation.client_io.read_ios;
        cumulative.read_bytes += observation.client_io.read_bytes;
        cumulative.write_ios += observation.client_io.write_ios;
        cumulative.write_bytes += observation.client_io.write_bytes;
        status->set_ready(last != 0 && now - last < 3000);
        ready &= status->ready();
    }
    reply.set_ready(ready);
    if (ready) {
        auto* counters = reply.mutable_cumulative_io();
        counters->set_read_ios(cumulative.read_ios);
        counters->set_read_bytes(cumulative.read_bytes);
        counters->set_write_ios(cumulative.write_ios);
        counters->set_write_bytes(cumulative.write_bytes);
    }
    reply.set_observation_generation(_observation_generation);
    if (!request.page_size()) return grpc::Status::OK;

    auto first = _observed_pgs.begin();
    if (!request.cursor().empty()) {
        if (request.observation_generation() != _observation_generation)
            return {grpc::StatusCode::ABORTED, "PG observations changed"};
        const auto& cursor = request.cursor();
        const auto separator = cursor.find('/');
        std::pair<uint64_t, uint64_t> key{};
        if (separator == std::string::npos)
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid PG cursor"};
        const auto middle = cursor.data() + separator;
        const auto end = cursor.data() + cursor.size();
        const auto pool = std::from_chars(cursor.data(), middle, key.first);
        const auto pg = std::from_chars(middle + 1, end, key.second);
        if (pool.ec != std::errc{} || pool.ptr != middle || pg.ec != std::errc{} || pg.ptr != end)
            return {grpc::StatusCode::INVALID_ARGUMENT, "invalid PG cursor"};
        first = _observed_pgs.upper_bound(key);
    }
    const auto count = std::min(request.page_size(), uint32_t{64});
    for (uint32_t i = 0; first != _observed_pgs.end() && i < count; ++i) {
        const auto& observed = first->second;
        auto& pg = *reply.add_pgs();
        pg.set_pool_id(first->first.first);
        pg.set_pg_id(first->first.second);
        pg.set_leader_id(-1);
        pg.set_applied_revision(-1);
        if (const auto& local = observed.local) {
            pg.set_shard_id(local->shard);
            pg.set_applied_revision(local->version);
            pg.set_mode(local->immutable ? msg::IMMUTABLE : msg::MUTABLE);
            pg.set_state(local->active ? msg::OSD_PG_ACTIVE : msg::OSD_PG_RECOVERED);
            if (local->immutable) for (const auto id : local->osds) pg.add_members(id);
        }
        if (const auto& leader = observed.leader) {
            pg.set_shard_id(leader->shard);
            pg.set_term(leader->term);
            pg.set_leader_id(leader->leader_id);
            for (const auto id : leader->members) pg.add_members(id);
        }
        if (const auto& proof = observed.membership) {
            pg.set_shard_id(proof->committed.shard);
            pg.set_committed_membership_index(proof->committed.committed_index);
            for (const auto id : proof->committed.members) pg.add_committed_members(id);
        }
        if (observed.deleting) pg.set_state(msg::OSD_PG_DELETING);
        if (const auto shard = observed.frozen_shard) {
            pg.set_shard_id(*shard);
            pg.set_state(msg::OSD_PG_FROZEN);
            pg.set_mode(msg::IMMUTABLE);
        }
        if (observed.local && !observed.deleting) {
            pg.set_sealed_placement_epoch(observed.sealed_epoch);
            pg.set_retired_placement_epoch(observed.retired_epoch);
        }
        if (const auto& completion = observed.target_completion; completion && !observed.deleting) {
            if (!observed.local) {
                pg.set_shard_id(completion->shard);
                pg.set_mode(msg::IMMUTABLE);
                pg.set_state(msg::OSD_PG_RECOVERED);
            }
            auto& target = *pg.mutable_immutable_target_completion();
            target.set_epoch(completion->epoch);
            target.set_activated(completion->activated);
            for (const auto id : completion->members) target.add_members(id);
        }
        if (++first != _observed_pgs.end() && i + 1 == count)
            reply.set_next_cursor(std::to_string(pg.pool_id()) + "/" + std::to_string(pg.pg_id()));
    }
    return grpc::Status::OK;
}

void controlplane::probe_management_shards() {
    const auto now = std::chrono::steady_clock::now();
    if (now < _next_management_probe) return;
    _next_management_probe = now + std::chrono::seconds(1);

    auto& runtime = core_sharded::get_core_sharded();
    for (uint32_t shard = 0; shard < _management_shards.size(); ++shard) {
        auto observation = _management_shards[shard];
        if (observation->outstanding.exchange(true, std::memory_order_acq_rel)) continue;
        const auto rc = runtime.invoke_on(shard, [observation] {
            const std::lock_guard lock(observation->sample_mutex);
            ++observation->progress;
            observation->last_progress_ms = management_clock_ms();
            observation->client_io = observability::shard_client_io;
            observation->outstanding.store(false, std::memory_order_release);
        });
        if (rc) observation->outstanding.store(false, std::memory_order_release);
    }
}
