// Copyright (c) 2026 OmniChunkStore contributors. Licensed under Mulan PSL v2.
#include "pg.h"
#include "decision_proposal.h"
#include "decision_store.h"
#include "transport/rpc/connect_cache.h"
#include "transport/rpc/rpc_controller.h"
#include "runtime/core_sharded.h"

#include <cstdlib>

namespace immutable {
namespace {
struct rpc_call {
    msg::rpc_controller controller;
    osd::write_reply response;
    std::shared_ptr<osd::immutable_replica_request> request;
    std::shared_ptr<msg::rpc_connection> connection;
    uint32_t shard;
    completion done;
    void complete() {
        if (std::getenv("OMNISTORE_TEST_TRACE_DECISION_DUTY") &&
            (controller.Failed() || response.state()))
            SPDK_NOTICELOG("Immutable replica %s RPC: transport=%s state=%d\n",
                           request->Phase_Name(request->phase()).c_str(), controller.ErrorText().c_str(), response.state());
        int rc = controller.Failed() ? -EAGAIN : response.state();
        auto callback = std::move(done);
        core_sharded::get_core_sharded().invoke_on(shard,
          [this, callback = std::move(callback), rc]() { callback(rc); delete this; });
    }
};
}
void pg::send(int node, std::shared_ptr<osd::immutable_replica_request> op, completion done) {
    if (node == _node) { replica(op.get(), [op, done = std::move(done)](int rc) { done(rc); }); return; }
    auto connection = _connections->get_connect(_shard, node);
    if (!connection) {
        if (std::getenv("OMNISTORE_TEST_TRACE_DECISION_DUTY"))
            SPDK_NOTICELOG("Immutable replica %s: no connection to member %d\n",
                           op->Phase_Name(op->phase()).c_str(), node);
        return done(-EAGAIN);
    }
    auto* call = new rpc_call{{}, {}, std::move(op), std::move(connection), _shard, std::move(done)};
    osd::internal_rpc_service_osd_Stub stub(call->connection.get());
    stub.process_immutable_replica(&call->controller, call->request.get(), &call->response,
        google::protobuf::NewCallback(call, &rpc_call::complete));
}

void pg::repair_decision_member(std::shared_ptr<raft_server_t> raft, int64_t term,
                                std::shared_ptr<osd::immutable_replica_request> request,
                                decision_identity identity, int target, int source_index, completion done) {
    if (_frozen || !raft->owns_leader_completion(term)) return done(err::PG_NOT_LEADER);
    if (const auto result = _decisions->check_committed(request->epoch(), request->object_name(), identity))
        return done(result);
    while (source_index < _config.members_size() && _config.members(source_index) == target) ++source_index;
    if (source_index == _config.members_size()) return done(-ENOENT);
    const auto source = _config.members(source_index);
    send(source, request, [self = shared_from_this(), raft, term, request, identity, target, source_index,
                            done = std::move(done)](int result) mutable {
        if (!result) return done(0);
        self->repair_decision_member(std::move(raft), term, std::move(request), identity, target,
          source_index + 1, [result, done = std::move(done)](int next) mutable {
              done(next == -ENOENT && (result == -EAGAIN || result == -EBUSY) ? result : next);
          });
    });
}

void pg::resume_decision_work() {
    if (!_decisions || _duty_inflight || status()) return;
    const auto now = spdk_get_ticks();
    if (now < _next_duty_at) return;
    _next_duty_at = now + spdk_get_ticks_hz();
    _audit_turn = !_audit_turn;
    auto duty = _audit_turn ? _decisions->next_duty(_audit_cursor, true) : std::nullopt;
    const bool audit = duty.has_value();
    if (!duty) duty = _decisions->next_duty(_duty_cursor);
    if (!duty) return;
    (audit ? _audit_cursor : _duty_cursor) = duty->key;
    osd::immutable_replica_request request;
    request.set_pool_id(_pool);
    request.set_pg_id(_id);
    request.set_epoch(_config.epoch());
    request.set_primary(primary());
    request.set_object_name(duty->key.first);
    request.set_member_target(duty->key.second);
    request.set_phase(duty->remove ? osd::immutable_replica_request::DECISION_REMOVE_MEMBER
                                   : osd::immutable_replica_request::DECISION_PUBLISH_MEMBER);
    if (!duty->remove) {
        request.set_sha256(duty->identity.digest.data(), duty->identity.digest.size());
        request.set_expected_size(duty->identity.size);
    }
    _duty_inflight = true;
    const bool trace_duty = std::getenv("OMNISTORE_TEST_TRACE_DECISION_DUTY") != nullptr;
    if (trace_duty)
        SPDK_NOTICELOG("Immutable PG %lu.%lu starting decision duty on member %d remove=%d\n",
                      _pool, _id, duty->key.second, duty->remove);
    auto complete = [self = shared_from_this(), member = duty->key.second, remove = duty->remove, trace_duty](int rc) {
        self->_duty_inflight = false;
        if (trace_duty && rc)
            SPDK_NOTICELOG("Immutable PG %lu.%lu decision duty on member %d failed: %d\n",
                          self->_pool, self->_id, member, rc);
        if (!rc) {
            SPDK_NOTICELOG("Immutable PG %lu.%lu acknowledged %s on member %d\n",
                           self->_pool, self->_id, remove ? "cleanup" : "publication", member);
        }
    };
    if (!audit) return decide(request, _decision_raft.lock(), std::move(complete));
    auto probe = std::make_shared<osd::immutable_replica_request>(request);
    probe->set_phase(osd::immutable_replica_request::DECISION_VERIFY);
    const auto raft = _decision_raft.lock();
    const auto term = raft->raft_get_current_term();
    send(duty->key.second, std::move(probe),
      [self = shared_from_this(), raft, term, request = std::move(request), complete = std::move(complete)](int rc) mutable {
        if (rc != -ENOENT) {
            self->_duty_inflight = false;
            return;
        }
        if (!raft->owns_leader_completion(term)) {
            self->_duty_inflight = false;
            return;
        }
        self->decide(request, raft, std::move(complete));
    });
}

void pg::import_staged_migration(uint64_t fence_revision, std::vector<std::pair<std::string, std::string>> records,
                                 const std::array<unsigned char, 32>& digest, completion complete) {
    auto raft = _decision_raft.lock();
    if (!can_stage_migration() || !_staged_decisions || !raft) return complete(-EAGAIN);
    import_migration_records(std::move(raft), _staged_decisions, _config.epoch(), fence_revision,
                             std::move(records), digest, std::move(complete));
}

void pg::activate_staged_migration(uint64_t fence_revision, const std::array<unsigned char, 32>& digest,
                                  const migration_authorizer& authorize, completion complete) {
    if (_stopping) return complete(-ESHUTDOWN);
    if (!authorize) return complete(-EACCES);
    const auto epoch = _config.epoch();
    authorize(_pool, _id, epoch, fence_revision, digest,
        [self = shared_from_this(), epoch, fence_revision, digest, complete = std::move(complete)](int result) mutable {
            auto on_owner = [self, epoch, fence_revision, digest, complete, result]() mutable {
                if (result) return complete(result);
                if (self->_stopping) return complete(-ESHUTDOWN);
                if (self->_config.epoch() != epoch || self->_decision_raft.expired()) return complete(-EAGAIN);
                if (self->_decisions && self->_config.requires_decision_raft()) {
                    return complete(self->_decisions->has_durable_migration_seal(fence_revision, digest) ? 0 : -EINVAL);
                }
                if (!self->can_stage_migration() || !self->_staged_decisions) return complete(-EAGAIN);
                self->persist_migration_activation(*self->_staged_decisions, fence_revision, digest, std::move(complete));
            };
            const auto dispatched = core_sharded::get_core_sharded().invoke_on(self->_shard, std::move(on_owner));
            if (dispatched) complete(dispatched);
        });
}

void pg::begin_delete(std::string_view object, completion done) {
    if (!_decisions) return done(-ENOTSUP);
    if (_frozen) return done(-EAGAIN);
    const auto raft = _decision_raft.lock();
    if (!raft || !raft->raft_is_leader()) return done(err::PG_NOT_LEADER);
    submit_decision(*raft, {decision_operation::begin_delete, _config.epoch(), object}, std::move(done));
}

void pg::decide(const osd::immutable_replica_request& request,
                std::shared_ptr<raft_server_t> raft, completion done) {
    if (!raft || !_decisions || _frozen) return done(-EAGAIN);
    const bool removing = request.phase() == osd::immutable_replica_request::DECISION_REMOVE_MEMBER;
    if (request.object_name().empty() || request.object_name().size() > 4096 ||
        !request.data().empty() || (removing ? !request.sha256().empty() : request.sha256().size() != 32) ||
        request.expected_size() > object_store::blob_size) return done(-EINVAL);
    auto verify = std::make_shared<osd::immutable_replica_request>(request);
    verify->set_phase(osd::immutable_replica_request::DECISION_VERIFY);
    if (const auto rc = replica_status(_frozen, _config, *verify, true)) return done(rc);
    decision_identity identity;
    std::copy(request.sha256().begin(), request.sha256().end(), identity.digest.begin());
    identity.size = request.expected_size();
    if (request.phase() == osd::immutable_replica_request::DECISION_VALIDATE_READ) {
        if (const auto rc = status(); rc) return done(rc);
        if (const auto rc = _decisions->read_status(request.object_name()); rc) return done(rc);
        return done(_decisions->check_committed(request.epoch(), request.object_name(), identity));
    }
    if (request.phase() == osd::immutable_replica_request::DECISION_RESERVE) {
        return submit_decision(*raft, {decision_operation::reserve, request.epoch(),
                                       request.object_name(), identity}, std::move(done));
    }
    if (removing || request.phase() == osd::immutable_replica_request::DECISION_PUBLISH_MEMBER) {
        const auto target = request.member_target();
        if (std::ranges::find(_config.members(), target) == _config.members().end()) return done(-EINVAL);
        if (const auto rc = raft_state_to_errno(raft->raft_get_op_state()); rc) return done(rc);
        const auto term = raft->raft_get_current_term();
        if (!raft->owns_leader_completion(term)) return done(err::PG_NOT_LEADER);
        if (removing) {
            if (!_decisions->has_delete_intent(request.object_name())) return done(-EAGAIN);
            verify->set_phase(osd::immutable_replica_request::DECISION_REMOVE);
        } else {
            if (const auto rc = _decisions->check_committed(request.epoch(), request.object_name(), identity))
                return done(rc);
            verify->set_phase(osd::immutable_replica_request::DECISION_PUBLISH);
        }
        verify->clear_member_target();
        const auto operation = removing ? decision_operation::acknowledge_delete
                                        : decision_operation::acknowledge_publish;
        auto acknowledge = [self = shared_from_this(), raft, term, verify, identity, target, operation, done = std::move(done)](int rc) mutable {
            if (rc) return done(rc);
            if (self->_frozen || !raft->owns_leader_completion(term)) return done(err::PG_NOT_LEADER);
            decision_command ack{operation, verify->epoch(), verify->object_name(), identity};
            ack.member = target;
            submit_decision(*raft, ack, std::move(done));
        };
        return send(target, verify, [self = shared_from_this(), raft, term, verify, identity, target, removing,
                                     acknowledge = std::move(acknowledge)](int result) mutable {
            if (result != -ENOENT || removing) return acknowledge(result);
            auto repair = std::make_shared<osd::immutable_replica_request>(*verify);
            repair->set_phase(osd::immutable_replica_request::DECISION_REPAIR_SOURCE);
            repair->set_repair_target(target);
            self->repair_decision_member(raft, term, std::move(repair), identity, target, 0,
              [self, raft, term, verify, identity, target, acknowledge = std::move(acknowledge)](int result) mutable {
                  if (result) return acknowledge(result);
                  if (self->_frozen || !raft->owns_leader_completion(term)) return acknowledge(err::PG_NOT_LEADER);
                  if (const auto rc = self->_decisions->check_committed(verify->epoch(), verify->object_name(), identity))
                      return acknowledge(rc);
                  self->send(target, verify, std::move(acknowledge));
              });
        });
    }
    if (request.phase() != osd::immutable_replica_request::DECISION_COMMIT) return done(-EINVAL);
    auto self = shared_from_this();
    commit_verified(std::move(raft), request.epoch(), request.object_name(), identity,
      {_config.members().begin(), _config.members().end()},
      _config.immutable_min_copy() ? static_cast<size_t>(_config.immutable_min_copy()) : _config.members_size(),
      [self, verify](int32_t member, completion verified) {
          self->send(member, verify, [self, verified = std::move(verified)](int rc) {
              verified(self->_frozen ? -EAGAIN : rc);
          });
      }, std::move(done));
}
}
