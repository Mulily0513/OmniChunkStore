/* Copyright (c) 2023 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include "spdk/stdinc.h"

// #include "spdk/bdev.h"
// #include "spdk/env.h"
// #include "spdk/event.h"
// #include "spdk/blob_bdev.h"
// #include "spdk/blob.h"
#include "spdk/log.h"

SPDK_LOG_REGISTER_COMPONENT(osd)
#include "spdk/string.h"
#include "localstore/core/blob_manager.h"
#include "localstore/objectstore/blob_recovery.h"
#include "localstore/storage_manager.h"
#include "pg/mutable/raftgroup/disk_log.h"
#include "pg/mutable/raftgroup/pg_group.h"
#include "pg/mutable/runtime.h"
#include "pg/immutable/decision_proposal.h"
#include "pg/immutable/pg.h"
#include "runtime/memory/dma_buffer_pool.h"
#include "pg/blob_types.h"
#include "pg/immutable/decision_state_machine.h"
#include "pg/mutable/raftgroup/raft.h"

#include <csignal>
#include <thread>
#include <unistd.h>
#include "runtime/md5.h"


#include <boost/property_tree/ptree.hpp>
#include <boost/property_tree/json_parser.hpp>

static const char* g_json_conf{nullptr};
static bool g_mkfs{false};
static bool g_decision_recovery{false};

typedef struct
{
	std::string bdev_disk;
	std::string osd_uuid;
}server_t;

uint64_t global_index = 1;

log_entry_t generate_log_entry(uint64_t type, const std::string meta, const std::string data){
    log_entry_t entry;

    entry.index = global_index++;
    entry.term_id = 1;
    entry.size = data.size();
    entry.type = type;
    entry.meta = meta;

    if (entry.size % 4096 != 0) {
        SPDK_ERRLOG("data size:%lu not align.\n", entry.size);
        return log_entry_t{};
    }	

	entry.data = make_buffer_list(entry.size / 4096);
    int i = 0;
    for (auto sbuf : entry.data) {
        sbuf.append(data.c_str() + i * 4096, 4096);
        i++;
    }

    auto data_md5 = utils::md5((char *)data.c_str(), data.size());
	SPDK_WARNLOG("index: %lu term_id %lu type: %lu size: %lu meta: %s data md5: %s\n",
        entry.index, entry.term_id, entry.type, entry.size, entry.meta.c_str(), data_md5.c_str());
    return entry;
}

class decision_test_complete final : public state_machine_apply {
public:
    explicit decision_test_complete(std::function<void(int, int)> done) : _done(std::move(done)) {}
    void finish(int rc) override { _done(rc, proposal_result()); }
private:
    std::function<void(int, int)> _done;
};

static spdk_blob* g_decision_raft_log{};

struct decision_raft_test {
    explicit decision_raft_test(int node) : group(node, nullptr, 20, 100, 150) {}
    pg_group_t group;
    std::shared_ptr<raft_server_t> raft;
    std::shared_ptr<immutable::decision_store> store;
    unsigned submitted{};
    bool waiting{};
    bool restarting{};
    bool paired{};
    bool checked_stale_verification{};
    raft_term_t verification_term{};
    std::vector<std::function<void(int)>> delayed_verifications;
    spdk_poller* poller{};

    static int poll(void* arg) {
        auto& test = *static_cast<decision_raft_test*>(arg);
        if (std::getenv("OMNISTORE_EMPTY_MIGRATION")) {
            if (!test.raft->raft_is_leader() || test.waiting) return SPDK_POLLER_IDLE;
            test.waiting = true;
            const auto digest = test.store->migration_content_digest(42, {});
            if (!digest || test.store->has_durable_migration_seal(42, *digest)) {
                spdk_app_stop(-EIO);
                return SPDK_POLLER_BUSY;
            }
            immutable::import_migration_records(test.raft, test.store, 7, 42, {}, *digest, [](int result) {
                if (result) return spdk_app_stop(result);
                std::fprintf(stderr, "empty migration seal is durable\n");
                if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
            });
            return SPDK_POLLER_BUSY;
        }
        if (!test.delayed_verifications.empty() && test.raft->raft_is_leader() &&
            test.raft->raft_get_current_term() > test.verification_term) {
            auto callbacks = std::move(test.delayed_verifications);
            test.delayed_verifications.clear();
            for (auto& callback : callbacks) callback(0);
            return SPDK_POLLER_BUSY;
        }
        if (test.restarting && test.submitted == 3 && !test.waiting) {
            spdk_poller_unregister(&test.poller);
            test.group.stop(0, [](void* arg, int stop_rc) {
                if (stop_rc) return spdk_app_stop(stop_rc);
                const auto queued = spdk_thread_send_msg(spdk_get_thread(), [](void* data) {
                    auto* fixture = static_cast<decision_raft_test*>(data);
                    delete fixture;
                    storage_fini([](void*, int storage_rc) {
                        core_sharded::stop_all();
                        spdk_app_stop(storage_rc);
                    }, nullptr);
                }, arg);
                if (queued) spdk_app_stop(queued);
            }, &test);
            return SPDK_POLLER_BUSY;
        }
        const unsigned limit = test.restarting ? 3 : 6;
        if (!test.raft->raft_is_leader() || test.waiting || test.submitted == limit) return SPDK_POLLER_IDLE;
        const auto step = test.submitted++;
        test.waiting = true;
        const immutable::decision_identity identity{{static_cast<uint8_t>(step == 1 ? 2 : 1)}, 41};
        using operation = immutable::decision_operation;
        const std::vector<int32_t> members{1, 2, 3};
        immutable::decision_command command{operation::reserve, test.paired ? uint64_t{1} : uint64_t{7},
                                            step == 2 ? (test.restarting ? "third" : "second") : "first", identity};
        if (step == 3) {
            command.operation = operation::commit;
        } else if (step == 4) {
            command.operation = operation::acknowledge_publish;
            command.member = 1;
        }
        auto completed = [&test, step](int rc) {
            if (rc != (step == 1 ? -EEXIST : 0)) return spdk_app_stop(-EIO);
            if (test.paired) {
                std::fprintf(stderr, "Paired Immutable partition and decision reserve are durable\n");
                if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
                return;
            }
            if (step == 2 && test.restarting) {
                std::fprintf(stderr, "reopened Raft rejected the old conflict and committed a new decision\n");
                test.waiting = false;
                return;
            }
            if (step == 5) {
                std::fprintf(stderr, "Raft committed the decision, one publish acknowledgement and an imported tombstone\n");
                if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
                return;
            }
            test.waiting = false;
        };
        if (step == 3) {
            if (!test.checked_stale_verification) {
                test.verification_term = test.raft->raft_get_current_term();
                immutable::commit_verified(test.raft, command.epoch, std::string(command.object), identity,
                  members, members.size(), [&test](int32_t, auto done) { test.delayed_verifications.push_back(std::move(done)); },
                  [&test](int rc) {
                      if (rc != err::PG_NOT_LEADER) return spdk_app_stop(-EIO);
                      test.checked_stale_verification = true;
                      --test.submitted;
                      test.waiting = false;
                      std::fprintf(stderr, "New Raft term rejected stale replica verification\n");
                  });
                test.raft->raft_become_follower();
                return SPDK_POLLER_BUSY;
            }
            immutable::commit_verified(test.raft, command.epoch, std::string(command.object), identity,
              members, members.size(), [](int32_t member, auto done) { done(member == 3 ? -EAGAIN : 0); },
              [raft = test.raft, epoch = command.epoch, object = std::string(command.object), identity,
               members, completed = std::move(completed)](int rc) mutable {
                  if (rc != -EAGAIN) return spdk_app_stop(-EIO);
                  immutable::commit_verified(raft, epoch, std::move(object), identity, members, members.size(),
                    [](int32_t, auto done) { done(0); }, std::move(completed));
              });
        } else if (step == 5) {
            auto records = test.store->snapshot_records();
            std::string imported(38, '\0');
            imported[0] = 2;
            imported[1] = 4;
            records.emplace_back("imported", std::move(imported));
            std::sort(records.begin(), records.end());
            const auto digest = test.store->migration_content_digest(42, records);
            if (!digest) { spdk_app_stop(-EIO); return SPDK_POLLER_BUSY; }
            immutable::import_migration_records(test.raft, test.store, command.epoch, 42,
                                                std::move(records), *digest, std::move(completed));
        } else {
            immutable::submit_decision(*test.raft, command, std::move(completed));
        }
        return SPDK_POLLER_BUSY;
    }
};

static void test_decision_raft(kvstore& kv) {
    const auto* seed_node = std::getenv("OMNISTORE_DECISION_SEED_NODE");
    if (seed_node && (seed_node[0] < '1' || seed_node[0] > '3' || seed_node[1]))
        return spdk_app_stop(-EINVAL);
    const int node = seed_node ? seed_node[0] - '0' : 1;
    const bool paired = seed_node || std::getenv("OMNISTORE_DECISION_PAIRED");
    if (paired && !g_mkfs) return spdk_app_stop(-EINVAL);
    std::vector<int32_t> members = paired && !seed_node ? std::vector<int32_t>{1} : std::vector<int32_t>{1, 2, 3};
    if (const auto* order = std::getenv("OMNISTORE_DECISION_SEED_ORDER")) {
        const std::string_view placement(order);
        if (!seed_node || placement.size() != members.size() ||
            !std::ranges::is_permutation(placement, std::string_view("123"))) return spdk_app_stop(-EINVAL);
        std::ranges::transform(placement, members.begin(), [](char member) { return member - '0'; });
    }
    std::vector<pg::osd_info_t> peers;
    for (const auto member : members) {
        pg::osd_info_t peer{};
        peer.node_id = member;
        peer.address = "127.0.0.1";
        peer.sharded_ports[0].port = seed_node ? 35500 + member : 12345;
        peers.push_back(std::move(peer));
    }
    auto store = immutable::decision_store::create(kv, 1, 2, paired ? 1 : 7, members, paired ? members.size() : 2);
    const auto rc = store->recover();
    if (rc) return spdk_app_stop(rc);
    if (!g_mkfs) {
        if (std::getenv("OMNISTORE_EMPTY_MIGRATION")) {
            const auto digest = store->migration_content_digest(42, {});
            if (!digest || !store->snapshot_records().empty() || !store->has_durable_migration_seal(42, *digest) ||
                store->has_durable_migration_seal(43, *digest)) return spdk_app_stop(-EIO);
            std::fprintf(stderr, "recovered empty migration seal with zero records\n");
            storage_fini([](void*, int result) {
                core_sharded::stop_all();
                spdk_app_stop(result);
            }, nullptr);
            return;
        }
        const auto records = store->snapshot_records();
        if (records.size() != 3 || records.front().first != "first" || records[1].first != "imported") return spdk_app_stop(-EIO);
        const auto record = immutable::decision::decode_record(7, members, records.front().second);
        const std::array<int32_t, 2> remaining{2, 3};
        if (!record || record->status() != immutable::decision::state::committed ||
            !std::ranges::equal(record->pending_publish(), remaining)) return spdk_app_stop(-EIO);
        const auto tombstone = immutable::decision::decode_record(7, members, records[1].second);
        if (!tombstone || tombstone->status() != immutable::decision::state::deleted)
            return spdk_app_stop(-EIO);
        const std::array<unsigned char, 32> expected_digest{
            0xec, 0x2c, 0x9f, 0xa9, 0x3a, 0x67, 0x08, 0x09,
            0x92, 0x7a, 0xe9, 0x24, 0xf2, 0xd2, 0x36, 0xc5,
            0xb3, 0xba, 0xc9, 0x39, 0xef, 0x89, 0xdf, 0x72,
            0xe1, 0x80, 0xe9, 0xff, 0x50, 0xaa, 0xa8, 0x9d,
        };
        if (store->durable_migration_digest(42) != expected_digest ||
            !store->has_durable_migration_seal(42, expected_digest) ||
            store->has_durable_migration_seal(43, expected_digest) ||
            store->durable_migration_digest(43) == expected_digest ||
            store->durable_migration_digest(0)) {
            return spdk_app_stop(-EIO);
        }
        std::fprintf(stderr, "recovered decision state matches the migration digest\n");
        std::fprintf(stderr, "recovered exactly the two pending publish duties and the imported tombstone\n");
    }
    auto start = [store, paired, seed_node, node, peers](void*, disk_log* log, int result) mutable {
          if (result) return spdk_app_stop(result);
          auto* test = new decision_raft_test(node);
          test->paired = paired;
          test->store = store;
          auto machine = std::make_shared<immutable::decision_state_machine>(store);
          if (!seed_node) peers.resize(1);
          auto poll_ready = [test](void*, int rc) {
              if (rc) return spdk_app_stop(rc);
              test->raft = test->group.get_pg(0, 1, 2);
              if (!test->raft) return spdk_app_stop(-ENOENT);
              test->raft->active_raft();
              test->poller = spdk_poller_register(decision_raft_test::poll, test, 1000);
              if (!test->poller) spdk_app_stop(-ENOMEM);
          };
          test->group.start([test, log, machine = std::move(machine), peers = std::move(peers), seed_node,
                             poll_ready = std::move(poll_ready)](void*, int rc) mutable {
              if (rc) return spdk_app_stop(rc);
              if (!g_mkfs) {
                  test->restarting = true;
                  test->submitted = 1;
                  test->group.load_pg(machine, 0, 1, 2, log, std::move(poll_ready), nullptr, nullptr);
                  return;
              }
              rc = test->group.create_pg(machine, 0, 1, 2, std::move(peers), log, nullptr);
              if (!seed_node || rc) return poll_ready(nullptr, rc);
              test->group.get_pg(0, 1, 2)->raft_set_op_state(raft_op_state::RAFT_INIT);
              global_storage(0).kvs()->on_pending_commit([](int rc) {
                  if (rc) return spdk_app_stop(rc);
                  std::fprintf(stderr, "Paired three-member decision group seed is durable\n");
                  if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
              });
          }, nullptr);
    };
    if (g_mkfs) {
        if (paired) {
            auto payload = std::make_shared<runtime::memory::dma_buffer_pool>(
              runtime::memory::dma_buffer_pool::config{.owner_shard = 0, .numa_node = -1,
                .block_size = 4096, .block_count = 1, .alignment = 4096, .name = "decision_fixture"});
            if (!payload->init()) return spdk_app_stop(-ENOMEM);
            immutable::create(node, 0, 1, 2, peers, nullptr, std::move(payload),
              [start = std::move(start)](int rc, std::shared_ptr<immutable::pg> partition) mutable {
                  if (rc) return spdk_app_stop(rc);
                  auto keep_alive = [start = std::move(start), partition = std::move(partition)](
                      void* arg, disk_log* log, int rc) mutable { start(arg, log, rc); };
                  make_immutable_decision_log(global_blobstore(0), global_io_channel(0), "1.2",
                                              std::move(keep_alive), nullptr, 0);
              });
            return;
        }
        make_immutable_decision_log(global_blobstore(0), global_io_channel(0), "1.2", std::move(start), nullptr, 0);
    } else {
        if (!g_decision_raft_log) return spdk_app_stop(-ENOENT);
        take_recovered_blob(0, g_decision_raft_log);
        start(nullptr, make_disk_log(global_blobstore(0), global_io_channel(0), g_decision_raft_log), 0);
    }
}

static void test_decision_snapshot(const std::shared_ptr<immutable::decision_store>& store, std::string_view phase) {
    constexpr raft_index_t index = 20;
    constexpr raft_term_t term = 3;
    const std::array<int32_t, 3> members{1, 2, 3};
    immutable::decision record(7);
    if (record.reserve(7, {{1}, 41})) return spdk_app_stop(-EIO);
    const auto records = store->snapshot_records();
    auto crash = [](const char* marker, int rc) {
        if (rc) return spdk_app_stop(rc);
        std::fprintf(stderr, "%s\n", marker);
        if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
    };
    auto receiver = std::make_shared<immutable::decision_state_machine>(store);
    if (receiver->prepare_snapshot_install(index, term)) return spdk_app_stop(-EIO);
    auto deliver = [receiver](std::string name, std::string bytes, std::function<void(int)> complete) {
        const auto size = bytes.size();
        std::string frame{static_cast<char>(size & 0xff), static_cast<char>(size >> 8)};
        frame += bytes;
        receiver->install_snapshot_object(name, frame.data(), frame.size(),
          [receiver, complete = std::move(complete)](void*, int rc) { complete(rc); }, nullptr);
    };

    if (phase == "stage" && g_mkfs && records.empty()) {
        deliver("ofirst", record.encode_record(), [crash](int rc) {
            crash("snapshot record flushed; crashing before publication", rc);
        });
        return;
    }
    if (phase == "publish" && !g_mkfs && records.empty()) {
        const auto first = record.encode_record();
        if (record.begin_delete(7, members)) return spdk_app_stop(-EIO);
        auto manifest = std::string("2");
        if (std::getenv("OMNISTORE_SNAPSHOT_MIGRATION_SEAL")) {
            const auto digest = store->migration_content_digest(42, {{"first", first}, {"second", record.encode_record()}});
            if (!digest) return spdk_app_stop(-EIO);
            manifest.push_back('\n');
            manifest += immutable::decision_store::migration_seal(42, *digest);
        }
        deliver("manifest", std::move(manifest), [receiver, deliver, bytes = record.encode_record(), crash](int rc) {
            if (rc) return spdk_app_stop(rc);
            receiver->finish_snapshot_install(index, term, [receiver, deliver, bytes, crash](void*, int partial_rc) {
                if (partial_rc != -EINVAL) return spdk_app_stop(-EIO);
                deliver("osecond", bytes, [receiver, crash](int stage_rc) {
                    if (stage_rc) return spdk_app_stop(stage_rc);
                    receiver->finish_snapshot_install(index, term, [receiver, crash](void*, int publish_rc) {
                        crash("snapshot published; crashing before Raft reset", publish_rc);
                    }, nullptr);
                });
            }, nullptr);
        });
        return;
    }
    if (phase == "verify" && !g_mkfs && records.size() == 2 && records[0].first == "first" &&
        records[0].second == record.encode_record() && records[1].first == "second") {
        auto deleting = immutable::decision::decode_record(7, members, records[1].second);
        if (!deleting || deleting->status() != immutable::decision::state::deleting)
            return spdk_app_stop(-EIO);
        if (std::getenv("OMNISTORE_SNAPSHOT_MIGRATION_SEAL")) {
            const auto digest = store->migration_content_digest(42, records);
            if (!digest || !store->has_durable_migration_seal(42, *digest)) return spdk_app_stop(-EIO);
            std::fprintf(stderr, "migration seal recovered with snapshot generation\n");
        }
        std::fprintf(stderr, "complete published snapshot recovered\n");
        immutable::decision_state_machine sender(store);
        int result = -EIO;
        sender.create_snapshot([&result](void*, int rc) { result = rc; }, nullptr);
        if (result || sender.snapshot_names(3) != std::vector<std::string>{"ofirst", "osecond", "manifest"})
            return spdk_app_stop(-EIO);
        std::vector<char> frame(4u << 20);
        while (const auto* name = sender.next_snapshot_name()) {
            sender.read_snapshot_next(frame.data(), [&result](void*, int rc) { result = rc; }, nullptr);
            if (result) return spdk_app_stop(result);
            auto receipt = std::make_shared<int>(-EIO);
            receiver->install_snapshot_object(*name, frame.data(), frame.size(),
              [receipt](void*, int rc) { *receipt = rc; }, nullptr);
            if (*receipt) return spdk_app_stop(*receipt);
        }
        sender.delete_snapshot([&result](void*, int rc) { result = rc; }, nullptr);
        if (result || sender.has_snapshot()) return spdk_app_stop(-EIO);
        storage_fini([](void*, int rc) {
            core_sharded::stop_all();
            spdk_app_stop(rc);
        }, nullptr);
        return;
    }
    spdk_app_stop(-EINVAL);
}

struct staged_migration_test {
    mutable_runtime runtime{1, nullptr, 20, 100, 150};
    std::shared_ptr<immutable::pg> partition;
    immutable::decision_store::migration_records records;
    immutable::decision_store::migration_digest digest;
    spdk_poller* poller{};

    static int import_when_leader(void* arg) {
        auto& test = *static_cast<staged_migration_test*>(arg);
        auto raft = test.runtime.find_raft(0, 1, 2);
        if (!raft || !raft->raft_is_leader()) return SPDK_POLLER_IDLE;
        spdk_poller_unregister(&test.poller);
        test.partition->import_staged_migration(42, std::move(test.records), test.digest, [](int rc) {
            if (rc) return spdk_app_stop(rc);
            std::fprintf(stderr, "staged Raft imported and sealed the manifest\n");
            if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
        });
        return SPDK_POLLER_BUSY;
    }
};

static void test_staged_migration(std::shared_ptr<immutable::pg> partition, std::string_view phase) {
    const std::array<int32_t, 1> members{1};
    auto encoding = immutable::decision_store::create(*global_storage(0).kvs(), 1, 2, 1, members, 1);
    immutable::decision_identity identity;
    const auto checksum = immutable::pg::digest("payload");
    std::copy(checksum.begin(), checksum.end(), identity.digest.begin());
    identity.size = 7;
    immutable::decision record(1);
    if (record.reserve(1, identity)) return spdk_app_stop(-EIO);
    immutable::decision_store::migration_records records{{"admitted", record.encode_record()}};
    const auto digest = encoding->migration_content_digest(42, records);
    if (!digest) return spdk_app_stop(-EIO);
    auto* test = new staged_migration_test;
    test->partition = std::move(partition);
    test->records = std::move(records);
    test->digest = *digest;
    test->runtime.start([test, phase](void*, int rc) {
        if (rc) return spdk_app_stop(rc);
        if (phase == "stage") {
            std::vector<::pg::osd_info_t> peers(1);
            peers.front().node_id = 1;
            peers.front().address = "127.0.0.1";
            peers.front().sharded_ports[0].port = 12345;
            return test->runtime.create_decision(0, 1, 2, std::move(peers), test->partition, [test](void*, int rc) {
                if (rc) return spdk_app_stop(rc);
                if (test->partition->uses_decision_raft() || test->partition->status() != -EAGAIN)
                    return spdk_app_stop(-EIO);
                test->poller = spdk_poller_register(staged_migration_test::import_when_leader, test, 1000);
                if (!test->poller) spdk_app_stop(-ENOMEM);
            }, nullptr, nullptr, true);
        }
        if (!g_decision_raft_log) return spdk_app_stop(-ENOENT);
        const bool stop_during_activation = phase == "activate-stop";
        const bool staged = phase == "activate" || stop_during_activation;
        test->runtime.load_decision(0, 1, 2, g_decision_raft_log, test->partition, [test, staged, stop_during_activation](void*, int rc) {
            if (rc) return spdk_app_stop(rc);
            const auto authorize = [](uint64_t pool, uint64_t pg, uint64_t epoch, uint64_t,
                                      auto, auto complete) {
                complete(pool == 1 && pg == 2 && epoch == 1 ? 0 : -EACCES);
            };
            if (staged) {
                if (test->partition->uses_decision_raft() || test->partition->status() != -EAGAIN)
                    return spdk_app_stop(-EIO);
                auto unauthorized = std::make_shared<int>(-EINPROGRESS);
                test->partition->activate_staged_migration(42, test->digest, {},
                    [unauthorized](int result) { *unauthorized = result; });
                if (*unauthorized != -EACCES || test->partition->config().requires_decision_raft() ||
                    test->partition->uses_decision_raft() || test->partition->status() != -EAGAIN)
                    return spdk_app_stop(-EIO);
                auto mismatched = test->digest;
                mismatched.front() ^= 1;
                auto rejected = std::make_shared<int>(-EINPROGRESS);
                test->partition->activate_staged_migration(42, mismatched, authorize, [rejected](int result) { *rejected = result; });
                if (*rejected != -EINVAL || test->partition->config().requires_decision_raft() ||
                    test->partition->uses_decision_raft() || test->partition->status() != -EAGAIN)
                    return spdk_app_stop(-EIO);
                if (stop_during_activation) {
                    auto activated = std::make_shared<int>(-EINPROGRESS);
                    test->partition->activate_staged_migration(42, test->digest, authorize,
                        [activated](int result) { *activated = result; });
                    if (*activated != -EINPROGRESS) return spdk_app_stop(-EIO);
                    return test->partition->stop([test, activated](int result) {
                        if (result || *activated != 0 || !test->partition->config().requires_decision_raft() ||
                            test->partition->status() != -EAGAIN)
                            return spdk_app_stop(-EIO);
                        std::fprintf(stderr, "PG close drained the pending migration activation\n");
                        if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
                    });
                }
                const auto* owner = spdk_get_thread();
                const auto authorize_off_shard = [authorize](auto pool, auto pg, auto epoch, auto revision,
                                                             auto digest, auto complete) {
                    std::thread([authorize, pool, pg, epoch, revision, digest, complete = std::move(complete)]() mutable {
                        authorize(pool, pg, epoch, revision, digest, std::move(complete));
                    }).join();
                };
                return test->partition->activate_staged_migration(42, test->digest, authorize_off_shard, [test, owner](int rc) {
                    if (rc || spdk_get_thread() != owner || !test->partition->uses_decision_raft()) return spdk_app_stop(-EIO);
                    std::fprintf(stderr, "staged Raft activated on its owner after off-shard authorization\n");
                    if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
                });
            }
            if (!test->partition->uses_decision_raft() || !test->partition->config().requires_decision_raft())
                return spdk_app_stop(-EIO);
            auto repeated = std::make_shared<int>(-EINPROGRESS);
            test->partition->activate_staged_migration(42, test->digest, authorize, [repeated](int result) { *repeated = result; });
            if (*repeated != 0) return spdk_app_stop(-EIO);
            auto stale = std::make_shared<int>(-EINPROGRESS);
            test->partition->activate_staged_migration(43, test->digest, authorize, [stale](int result) { *stale = result; });
            if (*stale != -EINVAL) return spdk_app_stop(-EIO);
            std::fprintf(stderr, "restarted migrated PG attached its Decision Raft\n");
            immutable::completion late_reply;
            auto late_result = std::make_shared<int>(-EINPROGRESS);
            test->partition->activate_staged_migration(42, test->digest,
                [&late_reply](auto, auto, auto, auto, auto, auto complete) { late_reply = std::move(complete); },
                [late_result](int result) { *late_result = result; });
            if (!late_reply || *late_result != -EINPROGRESS) return spdk_app_stop(-EIO);
            test->partition->stop([test, late_reply = std::move(late_reply), late_result](int rc) {
                if (rc) return spdk_app_stop(rc);
                late_reply(0);
                if (*late_result != -ESHUTDOWN) return spdk_app_stop(-EIO);
                test->runtime.stop(0, [test](void*, int rc) {
                    if (rc) return spdk_app_stop(rc);
                    storage_fini([test](void*, int rc) {
                        delete test;
                        core_sharded::stop_all();
                        spdk_app_stop(rc);
                    }, nullptr);
                }, nullptr);
            });
        }, nullptr, staged);
    }, nullptr);
}

static spdk_blob* g_legacy_fence_partition{};
static std::vector<localstore::object_blob_index> g_legacy_objects(1);

static void test_legacy_migration_fence() {
    auto payload = std::make_shared<runtime::memory::dma_buffer_pool>(
      runtime::memory::dma_buffer_pool::config{.owner_shard = 0, .numa_node = -1,
        .block_size = 4096, .block_count = 1, .alignment = 4096, .name = "legacy_fence_fixture"});
    if (!payload->init()) return spdk_app_stop(-ENOMEM);
    if (g_mkfs) {
        std::vector<::pg::osd_info_t> peers(1);
        peers.front().node_id = 1;
        immutable::create(1, 0, 1, 2, peers, nullptr, std::move(payload),
          [](int rc, std::shared_ptr<immutable::pg> partition) {
              if (rc) return spdk_app_stop(rc);
              if (partition->status() != 0) return spdk_app_stop(-EIO);
              osd::immutable_replica_request request;
              request.set_object_name("admitted");
              request.set_primary(1);
              request.set_epoch(1);
              request.set_phase(osd::immutable_replica_request::CLIENT_PREPARE);
              request.set_data("payload");
              request.set_expected_size(request.data().size());
              request.set_sha256(immutable::pg::digest(request.data()));
              auto waiting_for_drain = std::make_shared<bool>(false);
              partition->replica(&request, [partition, waiting_for_drain](int result) {
                  if (result || !*waiting_for_drain) return spdk_app_stop(-EIO);
                  partition->fence_legacy_migration([partition](int result) {
                      if (result) return spdk_app_stop(result);
                      unsigned count = 0;
                      const auto rc = partition->visit_fenced_legacy_records([&count](const auto& name, const auto& record) {
                          ++count;
                          return name == "admitted" && record.state() == osd::immutable_record::PREPARED &&
                                 record.sha256() == immutable::pg::digest("payload") ? 0 : -EIO;
                      });
                      if (rc || count != 1) return spdk_app_stop(-EIO);
                      std::fprintf(stderr, "fenced inventory preserved the admitted record identity\n");
                      std::fprintf(stderr, "legacy migration fence is durable after draining the admitted write\n");
                      if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
                  });
              });
              partition->fence_legacy_migration([waiting_for_drain](int result) {
                  if (result != -EAGAIN) return spdk_app_stop(-EIO);
                  *waiting_for_drain = true;
              });
              request.set_object_name("not-admitted");
              partition->replica(&request, [](int result) {
                  if (result != -EAGAIN) spdk_app_stop(-EIO);
              });
          });
        return;
    }
    if (!g_legacy_fence_partition) return spdk_app_stop(-ENOENT);
    std::shared_ptr<immutable::pg> partition;
    auto objects = g_legacy_objects.front().extract("1.2");
    if (objects.empty()) return spdk_app_stop(-ENOENT);
    const auto rc = immutable::restore(1, 0, 1, 2, g_legacy_fence_partition, std::move(objects.mapped()), nullptr,
                                       std::move(payload), &partition);
    if (rc) return spdk_app_stop(rc);
    if (const auto* phase = std::getenv("OMNISTORE_STAGED_MIGRATION"))
        return test_staged_migration(std::move(partition), phase);
    if (const auto* phase = std::getenv("OMNISTORE_MIGRATION_ACTIVATION")) {
        const std::array<int32_t, 1> members{1};
        auto& kv = *global_storage(0).kvs();
        auto store = immutable::decision_store::create(kv, 1, 2, 1, members, 1);
        if (const auto result = store->recover()) return spdk_app_stop(result);
        if (std::string_view(phase) == "verify") {
            const auto digest = store->durable_migration_digest(42);
            if (!digest || !store->has_durable_migration_seal(42, *digest) ||
                !partition->config().requires_decision_raft() || partition->has_legacy_migration_fence())
                return spdk_app_stop(-EIO);
            std::fprintf(stderr, "migrated authority configuration recovered with its seal\n");
            return partition->stop([](int result) {
                if (result) return spdk_app_stop(result);
                storage_fini([](void*, int rc) { core_sharded::stop_all(); spdk_app_stop(rc); }, nullptr);
            });
        }
        if (std::string_view(phase) != "activate" || partition->config().requires_decision_raft())
            return spdk_app_stop(-EIO);
        immutable::decision_identity identity;
        const auto checksum = immutable::pg::digest("payload");
        std::copy(checksum.begin(), checksum.end(), identity.digest.begin());
        identity.size = 7;
        raft::entry proposal;
        proposal.index = 1;
        proposal.metadata = *immutable::encode_decision({immutable::decision_operation::reserve, 1, "admitted", identity});
        store->apply(proposal, new decision_test_complete([store, partition, &kv](int io, int result) {
            if (io || result) return spdk_app_stop(io ? io : result);
            const auto digest = store->durable_migration_digest(42);
            if (!digest) return spdk_app_stop(-EIO);
            partition->persist_migration_activation(*store, 42, *digest, [](int rc) {
                if (rc != -EINVAL) spdk_app_stop(-EIO);
            });
            raft::entry seal;
            seal.index = 2;
            seal.metadata = immutable::decision_store::migration_seal(42, *digest);
            store->apply(seal, new decision_test_complete([store, partition, digest](int io, int result) {
                if (io || result) return spdk_app_stop(io ? io : result);
                partition->persist_migration_activation(*store, 42, *digest, [partition](int rc) {
                    if (rc || partition->status() != -EAGAIN) return spdk_app_stop(-EIO);
                    std::fprintf(stderr, "migrated authority configuration persisted without serving legacy writes\n");
                    if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
                });
            }));
            kv.commit([](void*, int rc) { if (rc) spdk_app_stop(rc); }, nullptr);
        }));
        kv.commit([](void*, int rc) { if (rc) spdk_app_stop(rc); }, nullptr);
        return;
    }
    unsigned count = 0;
    const auto inventory_rc = partition->visit_fenced_legacy_records([&count](const auto& name, const auto& record) {
        ++count;
        return name == "admitted" && record.state() == osd::immutable_record::PREPARED &&
               record.sha256() == immutable::pg::digest("payload") ? 0 : -EIO;
    });
    if (inventory_rc || count != 1) return spdk_app_stop(-EIO);
    std::fprintf(stderr, "recovered fenced inventory preserved the admitted record identity\n");
    int activation_result = 0;
    partition->persist_decision_activation([&activation_result](int result) {
        activation_result = result;
    });
    if (activation_result != -EAGAIN) return spdk_app_stop(-EIO);
    std::fprintf(stderr, "recovered migration fence rejected ordinary decision activation\n");
    osd::immutable_replica_request request;
    request.set_object_name("blocked");
    request.set_primary(1);
    request.set_epoch(1);
    request.set_phase(osd::immutable_replica_request::CLIENT_PREPARE);
    partition->replica(&request, [partition](int result) {
        if (result != -EAGAIN) return spdk_app_stop(-EIO);
        std::fprintf(stderr, "recovered legacy migration fence rejected a replica write\n");
        partition->stop([](int result) {
            if (result) return spdk_app_stop(result);
            storage_fini([](void*, int rc) { core_sharded::stop_all(); spdk_app_stop(rc); }, nullptr);
        });
    });
}

static void test_decision_recovery(kvstore& kv) {
    if (std::getenv("OMNISTORE_LEGACY_MIGRATION_FENCE")) return test_legacy_migration_fence();
    if (std::getenv("OMNISTORE_DECISION_RAFT")) return test_decision_raft(kv);
    const std::array<int32_t, 3> members{1, 2, 3};
    auto store = immutable::decision_store::create(kv, 1, 2, 7, members, 2);
    const auto rc = store->recover();
    if (rc) return spdk_app_stop(rc);
    using operation = immutable::decision_operation;
    if (const char* phase = std::getenv("OMNISTORE_DECISION_SNAPSHOT_PHASE"))
        return test_decision_snapshot(store, phase);
    raft::entry proposal;
    proposal.index = 9;
    proposal.metadata = *immutable::encode_decision({operation::reserve, 7, "object", {{1}, 41}});
    if (g_mkfs) {
        store->apply(proposal, new decision_test_complete([](int io, int result) {
            if (io || result) return spdk_app_stop(io ? io : result);
            std::fprintf(stderr, "decision flushed; killing before Raft checkpoint\n");
            if (::kill(::getpid(), SIGKILL) != 0) spdk_app_stop(-errno);
        }));
        kv.commit([](void*, int result) { if (result) spdk_app_stop(result); }, nullptr);
        return;
    }
    auto replay = std::make_shared<int>(-EIO);
    store->apply(proposal, new decision_test_complete([replay](int io, int result) {
        *replay = io ? io : result;
    }));
    if (*replay) return spdk_app_stop(*replay);
    proposal.index = 10;
    proposal.metadata = *immutable::encode_decision({operation::reserve, 7, "object", {{2}, 41}});
    store->apply(proposal, new decision_test_complete([](int io, int result) {
        if (io || result != -EEXIST) return spdk_app_stop(-EIO);
        std::fprintf(stderr, "replayed durable decision; conflicting identity rejected\n");
        storage_fini([](void*, int rc) {
            core_sharded::stop_all();
            spdk_app_stop(rc);
        }, nullptr);
    }));
    if (kv.need_commit()) spdk_app_stop(-EIO);
}

static void storage_init_complete(void *arg, int rberrno){
    if(rberrno != 0){
		SPDK_NOTICELOG("Failed to storage_init. %s\n", spdk_strerror(rberrno));
		spdk_app_stop(rberrno);
		return;
	}

	SPDK_WARNLOG("storage_init done\n");
    
	auto shard_id = core_sharded::get_core_sharded().this_shard_id();
	auto& gs = global_storage(shard_id);
	auto *kv = gs.kvs();

    std::string kk = "key";
	int i;
    for(i = 1; i <= 10; i++){
        std::string key = kk + std::to_string(i);
		std::string val = utils::random_string(20);
		SPDK_WARNLOG("put key %s value %s\n", key.c_str(), val.c_str());
        kv->put(key, val);
	}

	auto chkp_func = [](void* arg, int ckerrno){
      SPDK_WARNLOG("save_checkpoint return %d\n", ckerrno); 
	};
	kv->commit(
	  [kv, kk, chkp_func = std::move(chkp_func)](void *, int cerrno){
		if(cerrno){
			SPDK_WARNLOG("commit failed: %s\n", spdk_strerror(cerrno));
			return;
		}
		for(int i = 11; i < 21; i++){
    	    std::string key = kk + std::to_string(i);
			std::string val = utils::random_string(20);
			kv->put(key, val);
			SPDK_WARNLOG("put key %s value %s\n", key.c_str(), val.c_str());
		}
		kv->save_checkpoint(chkp_func, nullptr);
	  },
	  nullptr
	);	
}

static void append_done(void *arg, int rberrno){
    if(rberrno != 0){
		SPDK_NOTICELOG("Failed to append. %s\n", spdk_strerror(rberrno));
		spdk_app_stop(rberrno);
		return;
	}	  

	disk_log* dlog = (disk_log*)arg;
	dlog->load(
	  [](void *arg, int rberrno){
    	  if(rberrno != 0){
		  	SPDK_NOTICELOG("Failed to load. %s\n", spdk_strerror(rberrno));
		  	spdk_app_stop(rberrno);
		  	return;
		  }	            
	  },
	  nullptr);  
}

static void make_log_done(void *arg, struct disk_log* dlog, int rberrno){
    if(rberrno != 0){
		SPDK_NOTICELOG("Failed to make_disk_log. %s\n", spdk_strerror(rberrno));
		spdk_app_stop(rberrno);
		return;
	}	

    std::vector<log_entry_t> entries;
	for(int i = 1; i <= 10; i++){
		auto entry = generate_log_entry(1, std::to_string(i), utils::random_string(4096 + 4096 * (i % 2)));
		entries.emplace_back(std::move(entry));
	}
	dlog->append(entries, append_done, dlog);
}

static void test_disk_log_complete(void *arg, int rberrno){
    if(rberrno != 0){
		SPDK_NOTICELOG("Failed to storage_init. %s\n", spdk_strerror(rberrno));
		spdk_app_stop(rberrno);
		return;
	}

	SPDK_WARNLOG("storage_init done\n");

    auto shard_id = core_sharded::get_core_sharded().this_shard_id();
	make_disk_log(global_blobstore(shard_id), global_io_channel(core_sharded::get_core_sharded().this_shard_id()), "test", make_log_done, nullptr, shard_id);    
}

static void storage_load_complete(void *arg, int rberrno){
    if(rberrno != 0){
		SPDK_NOTICELOG("Failed to storage_load. %s\n", spdk_strerror(rberrno));
		spdk_app_stop(rberrno);
		return;
	}

    SPDK_WARNLOG("storage_load done\n");
	auto shard_id = core_sharded::get_core_sharded().this_shard_id();
	auto& gs = global_storage(shard_id);
	auto *kv = gs.kvs();

    std::string kk = "key";
	for(int i = 1; i < 25; i++)	{
        std::string key = kk + std::to_string(i);
		if(kv->get(key)){
            SPDK_WARNLOG("find key %s\n", key.c_str()); 
		}else{
            SPDK_WARNLOG("not find key %s\n", key.c_str());
		}
	}
}

static void
hello_start(void *arg)
{
    server_t *server = (server_t *)arg;

    SPDK_WARNLOG("bdev_disk is %s\n", server->bdev_disk.c_str());
    if (!buffer_pool_init()) return spdk_app_stop(-ENOMEM);
    if (g_decision_recovery) {
        if (core_sharded::system::capacity() != 1) return spdk_app_stop(-EINVAL);
        core_sharded::construct(core_sharded::system::begin(), core_sharded::system::capacity(), "decision-test");
        auto ready = [](void*, int rc) {
            if (rc) return spdk_app_stop(rc);
            core_sharded::get_core_sharded().invoke_on(0, [] {
                test_decision_recovery(*global_storage(0).kvs());
            });
        };
        if (g_mkfs) {
            std::string uuid = "ec772227-86b8-43db-a3dd-2d42aae57375";
            if (const auto* node = std::getenv("OMNISTORE_DECISION_SEED_NODE")) {
                if (node[0] < '1' || node[0] > '3' || node[1]) return spdk_app_stop(-EINVAL);
                uuid.back() = node[0];
            }
            storage_init(server->bdev_disk, uuid, true, ready, nullptr);
        } else {
            auto* bdev = spdk_bdev_get_by_name(server->bdev_disk.c_str());
            if (!bdev) return spdk_app_stop(-ENODEV);
            g_bs_space = {{0, spdk_bdev_get_num_blocks(bdev) * spdk_bdev_get_block_size(bdev)}};
            blob_scan_handlers handlers;
            if (std::getenv("OMNISTORE_LEGACY_MIGRATION_FENCE")) {
                localstore::register_object_blob_recovery(handlers, g_legacy_objects);
                handlers.emplace(blob_type::immutable_pg, blob_scan_handler{true, [](uint32_t shard, spdk_blob* blob) {
                    const auto attributes = log_xattr::parse_xattr(blob);
                    if (shard != 0 || !attributes || attributes->pg != "1.2" || g_legacy_fence_partition) return -EINVAL;
                    g_legacy_fence_partition = blob;
                    return 0;
                }});
            }
            if (std::getenv("OMNISTORE_DECISION_RAFT") || std::getenv("OMNISTORE_STAGED_MIGRATION")) {
                handlers.emplace(blob_type::immutable_decision_log, blob_scan_handler{true, [](uint32_t shard, spdk_blob* blob) {
                    const auto attributes = log_xattr::parse_xattr(blob);
                    if (shard != 0 || !attributes || attributes->pg != "1.2" || g_decision_raft_log) return -EINVAL;
                    g_decision_raft_log = blob;
                    return 0;
                }});
            }
            storage_load(server->bdev_disk, ready, nullptr, nullptr, std::move(handlers));
        }
        return;
    }
      //初始化log磁盘
    if(g_mkfs){
        //初始化log磁盘
        storage_init(server->bdev_disk, server->osd_uuid, true, storage_init_complete, arg);
    }else{
        storage_load(server->bdev_disk, storage_load_complete, arg);
    }
}

static void
storage_usage(void)
{
	printf(" -C <osd json config file> path to json config file\n");
	printf(" -f <mkfs> create new disk [true, false]\n");
    printf(" -D verify Immutable decision recovery on a disposable disk\n");
}

static bool mkfs_arg(char *arg){
    if(strcasecmp(arg, "true") == 0 || strcmp(arg, "1") == 0)
       return true;
    return false;
}

static int
storage_parse_arg(int ch, char *arg)
{
	switch (ch) {
    case 'C':
        g_json_conf = arg;
        break;
    case 'D':
        g_decision_recovery = true;
        break;
    case 'f':
        g_mkfs = mkfs_arg(arg);
        break;
	default:
		return -EINVAL;
	}
	return 0;
}

int
main(int argc, char **argv)
{
	struct spdk_app_opts opts = {};
	server_t server = {};
	int rc;

	spdk_app_opts_init(&opts, sizeof(opts));
	opts.name = "hello";

	// disable tracing because it's memory consuming
	opts.num_entries = 0;
	opts.print_level = ::spdk_log_level::SPDK_LOG_WARN;	

	if ((rc = spdk_app_parse_args(argc, argv, &opts, "C:f:D", NULL,
				      storage_parse_arg, storage_usage)) !=
	    SPDK_APP_PARSE_ARGS_SUCCESS) {
		exit(rc);
	}

    SPDK_WARNLOG("Osd config file is %s\n", g_json_conf);
    boost::property_tree::ptree pt;
    boost::property_tree::read_json(std::string(g_json_conf), pt);

    server.bdev_disk = pt.get_child("bdev_disk").get_value<std::string>();
    if (server.bdev_disk.empty()) {
        std::cerr << "No bdev name is specified" << std::endl;
		return -1;
    }

	/* Blocks until the application is exiting */
	rc = spdk_app_start(&opts, hello_start, &server);

	spdk_app_fini();
	buffer_pool_fini();

	return rc;
}
