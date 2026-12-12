// SPDX-License-Identifier: MulanPSL-2.0
#include "pg/mutable/runtime.h"

#include "localstore/core/blob_manager.h"
#include "localstore/storage_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "pg/blob_recovery.h"
#include "pg/immutable/decision_state_machine.h"
#include "pg/immutable/pg.h"
#include "pg/mutable/chunk_state_machine.h"
#include "pg/mutable/raftgroup/disk_log.h"
#include "pg/mutable/raftgroup/pg_group.h"

#include <csignal>
#include <cstdlib>
#include <string_view>

namespace {
void crash_after_decision_bootstrap_step(std::string_view step) {
    const auto* requested = std::getenv("OMNISTORE_TEST_DECISION_BOOTSTRAP_CRASH");
    if (requested && step == requested) {
        SPDK_ERRLOG("Decision bootstrap test crash at %.*s\n", static_cast<int>(step.size()), step.data());
        std::raise(SIGKILL);
    }
}
}

mutable_runtime::mutable_runtime(int node, std::shared_ptr<connect_cache> connections,
                                 int heartbeat, int lease, int election)
  : _group(std::make_unique<pg_group_t>(node, connections,
      heartbeat ? heartbeat : DEFAULT_HEARTBEAT_TIMER_PERIOD_MSEC,
      lease ? lease : DEFAULT_LEASE_MAINTENANCE_GRACE,
      election ? election : DEFAULT_ELECTION_TIMER_PERIOD_MSEC))
  , _connections(std::move(connections)) {}

mutable_runtime::~mutable_runtime() = default;

std::shared_ptr<raft_server_t> mutable_runtime::find_raft(uint32_t shard, uint64_t pool, uint64_t pg) {
    return _group->get_pg(shard, pool, pg);
}

void mutable_runtime::start(utils::complete_fun done, void* arg) { _group->start(std::move(done), arg); }
void mutable_runtime::stop(uint32_t shard, utils::complete_fun done, void* arg) {
    _group->stop(shard, std::move(done), arg);
}
void mutable_runtime::create(uint32_t shard, uint64_t pool, uint64_t id, std::vector<pg::osd_info_t> peers,
                             std::shared_ptr<const pg_event_handlers> events, created done) {
    struct creation {
        mutable_runtime* owner;
        uint32_t shard;
        uint64_t pool;
        uint64_t id;
        std::vector<pg::osd_info_t> peers;
        std::shared_ptr<const pg_event_handlers> events;
        created done;
    };
    auto pending = std::make_shared<creation>(creation{
        this, shard, pool, id, std::move(peers), std::move(events), std::move(done)});
    // A previous deletion may have removed its blob before its KV cleanup.
    // Clear that state before a new blob can be discovered by a restart.
    raft_server_t::clear_persistent_state(*global_storage(shard).kvs(), pool, id,
      [pending](int rc) mutable {
        if (rc)
            return pending->done(rc, {});
        const auto shard = pending->shard;
        const auto pool = pending->pool;
        const auto id = pending->id;
        auto op = std::make_unique<creation>(std::move(*pending));
    make_disk_log(global_blobstore(shard), global_io_channel(shard), pg_id_to_name(pool, id),
      [](void* arg, disk_log* log, int rc) {
        std::unique_ptr<creation> op(static_cast<creation*>(arg));
        if (rc) return op->done(rc, {});
        auto machine = std::make_shared<chunk_state_machine>();
        machine->set_pg(pg_id_to_name(op->pool, op->id));
        auto& group = *op->owner->_group;
        group.create_pg(machine, op->shard, op->pool, op->id, std::move(op->peers), log, op->events);
        op->done(0, std::make_shared<mutable_pg>(op->shard, op->owner->_connections,
                  group.get_pg(op->shard, op->pool, op->id), std::move(machine)));
      }, op.release(), shard);
      });
}

void mutable_runtime::restore(uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* blob,
                              object_store::container objects, std::shared_ptr<const pg_event_handlers> events,
                              created done) {
    take_recovered_blob(shard, blob);
    auto* log = make_disk_log(global_blobstore(shard), global_io_channel(shard), blob);
    auto machine = std::make_shared<chunk_state_machine>();
    _group->load_pg(machine, shard, pool, id, log,
      [this, shard, pool, id, machine, objects = std::move(objects), done = std::move(done)](void*, int rc) mutable {
        if (rc) return done(rc, {});
        machine->set_pg(pg_id_to_name(pool, id));
        localstore::take_recovered_objects(shard, objects);
        machine->load_object(std::move(objects));
        done(0, std::make_shared<mutable_pg>(shard, _connections, _group->get_pg(shard, pool, id), machine));
      }, nullptr, std::move(events));
}

bool mutable_runtime::has_decision_membership(uint32_t shard, uint64_t pool, uint64_t id) {
    return global_storage(shard).kvs()->get(pg_id_to_name(pool, id) + ".node_cfg").has_value();
}

void mutable_runtime::create_decision(uint32_t shard, uint64_t pool, uint64_t id,
                                      std::vector<pg::osd_info_t> peers,
                                      std::shared_ptr<immutable::pg> instance,
                                      utils::complete_fun done, void* arg,
                                      spdk_blob* bootstrap_log, bool stage_migration) {
    if (stage_migration ? !instance->can_stage_migration() : instance->has_legacy_migration_fence())
        return done(arg, -EAGAIN);
    if (!instance->matches(peers) || find_raft(shard, pool, id)) return done(arg, -EINVAL);
    for (const auto& peer : peers) {
        const auto endpoint = peer.sharded_ports.find(shard);
        if (endpoint == peer.sharded_ports.end() || !endpoint->second.port)
            return done(arg, -EINVAL);
    }
    auto& kv = *global_storage(shard).kvs();
    const auto& config = instance->config();
    const std::span<const int32_t> members(config.members().data(), config.members_size());
    const auto minimum = config.immutable_min_copy() ? static_cast<size_t>(config.immutable_min_copy()) : members.size();
    auto store = immutable::decision_store::create(kv, pool, id, config.epoch(), members, minimum);
    if (const auto rc = store->recover(); rc) return done(arg, rc);
    crash_after_decision_bootstrap_step("config");
    auto initialize = [this, shard, pool, id, peers = std::move(peers), instance = std::move(instance), store,
       done = std::move(done), &kv, stage_migration](void* arg, disk_log* log, int rc) mutable {
          if (rc) return done(arg, rc);
          crash_after_decision_bootstrap_step("log");
          const auto init_result = _group->create_pg(std::make_shared<immutable::decision_state_machine>(store),
                                                    shard, pool, id, std::move(peers), log, nullptr, true);
          if (init_result) return done(arg, init_result);
          auto raft = find_raft(shard, pool, id);
          kv.on_pending_commit([raft, instance, store, done = std::move(done), arg, stage_migration](int result) {
              if (result) return done(arg, result);
              if (stage_migration) {
                  instance->stage_decision_raft(store, raft);
                  raft->set_background_work([weak = std::weak_ptr<immutable::pg>(instance)] {
                      if (auto partition = weak.lock()) partition->resume_decision_work();
                  });
                  raft->active_raft();
                  return done(arg, 0);
              }
              crash_after_decision_bootstrap_step("membership");
              instance->persist_decision_activation([raft, instance, store, done = std::move(done), arg](int result) {
                  if (result) return done(arg, result);
                  instance->use_decision_raft(store, raft);
                  raft->set_background_work([weak = std::weak_ptr<immutable::pg>(instance)] {
                      if (auto partition = weak.lock()) partition->resume_decision_work();
                  });
                  raft->active_raft();
                  done(arg, 0);
              });
          });
      };
    if (!bootstrap_log) {
        return make_immutable_decision_log(global_blobstore(shard), global_io_channel(shard),
                                            pg_id_to_name(pool, id), std::move(initialize), arg, shard);
    }
    take_recovered_blob(shard, bootstrap_log);
    auto* log = make_disk_log(global_blobstore(shard), global_io_channel(shard), bootstrap_log);
    log->load([log, initialize = std::move(initialize)](void* arg, int result) mutable {
        if (!result && log->get_highest_index() == 0) return initialize(arg, log, 0);
        log->stop([log, result, initialize = std::move(initialize)](void* arg, int) mutable {
            delete log;
            initialize(arg, nullptr, result ? result : -EUCLEAN);
        }, arg);
    }, arg);
}

void mutable_runtime::load_decision(uint32_t shard, uint64_t pool, uint64_t id, spdk_blob* blob,
                                    std::shared_ptr<immutable::pg> instance, utils::complete_fun done, void* arg,
                                    bool stage_migration) {
    if (stage_migration ? !instance->can_stage_migration() : instance->has_legacy_migration_fence())
        return done(arg, -EAGAIN);
    const auto& config = instance->config();
    const std::span<const int32_t> members(config.members().data(), config.members_size());
    const auto minimum = config.immutable_min_copy() ? static_cast<size_t>(config.immutable_min_copy()) : members.size();
    auto store = immutable::decision_store::create(*global_storage(shard).kvs(), pool, id,
                                                    config.epoch(), members, minimum);
    if (const auto rc = store->recover(); rc) return done(arg, rc);
    take_recovered_blob(shard, blob);
    auto* log = make_disk_log(global_blobstore(shard), global_io_channel(shard), blob);
    _group->load_pg(std::make_shared<immutable::decision_state_machine>(store), shard, pool, id,
      log, [this, shard, pool, id, expected = std::vector<int32_t>(members.begin(), members.end()),
            instance = std::move(instance), store, done = std::move(done), stage_migration](void* arg, int rc) mutable {
          if (rc) return done(arg, rc);
          auto raft = find_raft(shard, pool, id);
          if (!raft) return done(arg, -ENOENT);
          auto& membership = raft->get_nodes_stat();
          auto actual = membership.get_node_ids();
          std::sort(expected.begin(), expected.end());
          std::sort(actual.begin(), actual.end());
          if (actual != expected || !membership.get_new_node_ids().empty()) return done(arg, -EUCLEAN);
          if (stage_migration) {
              instance->stage_decision_raft(store, raft);
              raft->set_background_work([weak = std::weak_ptr<immutable::pg>(instance)] {
                  if (auto partition = weak.lock()) partition->resume_decision_work();
              });
              raft->active_raft();
              return done(arg, 0);
          }
          instance->persist_decision_activation(
            [raft, instance, store, done = std::move(done), arg](int result) mutable {
                if (result) return done(arg, result);
                instance->use_decision_raft(std::move(store), raft);
                raft->set_background_work([weak = std::weak_ptr<immutable::pg>(instance)] {
                    if (auto partition = weak.lock()) partition->resume_decision_work();
                });
                done(arg, 0);
            });
      }, arg, nullptr);
}

void mutable_runtime::erase(uint32_t shard, uint64_t pool, uint64_t id, std::shared_ptr<mutable_pg> instance,
                            utils::complete_fun done, void* arg) {
    _group->delete_pg(shard, pool, id,
      [instance = std::move(instance), done = std::move(done)](void* arg, int rc) mutable {
          if (rc || !instance) return done(arg, rc);
          instance->destroy(std::move(done), arg);
      }, arg);
}
