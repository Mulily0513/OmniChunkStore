# Heavyweight Client V1

The Go SDK exposes one `Client`. Pool mode comes from the Monitor cluster map,
not from caller configuration. Both storage modes share metadata caching,
placement and the same DataRPC instance.

```text
Application / JuiceFS
          |
      Go Client
          |
          +-- Mutable: leader routing -> DataRPC -> Multi-Raft leader
          |
          +-- Immutable: reserve -> parallel prepare -> commit -> parallel publish
                         |              |                |              |
                       Monitor        DataRPC          Monitor        DataRPC
                         |              |                |              |
                        etcd         all replicas     VERIFY         all replicas
```

The public entry points are in `sdk/go/client.go`. Mutable operations reuse the
leader-aware executor. Immutable write and delete orchestration lives in
`sdk/go/internal/immutable`; placement and Monitor requests live in
`sdk/go/internal/routing`. `sdk/go/replicaverify` exposes the existing DataRPC
verification call to the Monitor module. The Monitor never handles payloads.

## Current Semantics

- `PutChunk` on Immutable pools uses fixed placement. By default it requires
  every replica to durably prepare and publish. An explicit Monitor pool
  `immutable_min_copy` below the replica count permits partial confirmation
  only with durable server-side handoff. Retrying an already committed identity
  resumes publication and can refill replicas missing its payload.
- Immutable `Delete` waits for durable local tombstones on every fixed replica
  before recording the Monitor tombstone. Local tombstones reject delayed
  prepare and publish even while the Monitor still has a commit decision.
  A failed or interrupted delete can leave some replicas pending; a retry must
  complete fanout. There is no background repair handoff yet.
- Normal SDK reads, stat and list use the existing routing. After a retryable
  read failure, the SDK can read an eligible Immutable secondary and verifies
  the Monitor decision before returning data. A tombstone prevents the fallback
  from returning stale data. If every replica is prepared but not published,
  a reader can use the committed identity to retry publication without the
  original payload or writer. Mutable reads and writes retain Raft semantics.
- After partial confirmation, the SDK can chase missing replicas with one
  bounded task per client. Monitor owns restart recovery. Dynamic Immutable
  membership is not supported; the default MinCopy still equals MaxCopy.

Pangu's published design motivates client-side payload fanout and separating
placement from data transfer. The fixed-placement, SHA-256 identity and etcd
decision protocol are OmniChunkStore choices for create-only objects, not a
claim about Pangu's append protocol. See [Immutable Replication](immutable-replication.md).

## Live Validation

Isolated three-OSD AIO clusters in WSL exercised `MinCopy=2`,
`MaxCopy=3` with the actual primary offline. `PutChunk` returned success
and the test client immediately received SIGKILL. A separate SDK process
read the expected range and returned the expected size from `Stat` before
the primary returned. After SIGKILL and restart of Monitor, the persisted
handoff still contained the missing primary. When that OSD restarted,
Monitor completed repair and direct reads from each OSD matched the payload.
The test used `TestLiveImmutablePrimaryReadRepair` phases `ready`,
`write-kill`, `offline-access`, and `verify`. This exercises server handoff,
not successful completion by the client Chasing worker. The same scenario
passed on TCP, Soft-RoCE, and mixed TCP/Soft-RoCE (`auto`, two dual-transport
OSDs and one TCP-only OSD). This is not a physical RDMA/NVMe result.

The server and SDK baseline is `7954328a`. These runs used fresh three-replica
clusters with AIO disks in WSL; RDMA runs used Soft-RoCE, not physical hardware.

| Case | Result |
| --- | --- |
| `TestLiveHeavyweightPublicAPI`, RDMA-only and mixed TCP/RDMA (`auto`) | Pass |
| Same SDK instance, Mutable write/stat/read/delete followed by Immutable operations (`OMNISTORE_MUTABLE_TEST_POOL` set) | Pass on a mixed cluster |
| JuiceFS Object: `TestOmniStoreAgainstCluster`, `TestOmniStoreCancelledRequestsAgainstCluster`, `TestChunkedEncryptedOmniStoreAgainstCluster` | Pass on TCP and RDMA |
| JuiceFS `TestOmniStoreFileSystemAgainstCluster`, with in-memory metadata and real Immutable storage | Pass on TCP and RDMA |

The native Go builds use `-tags omnistore_rdma`. The mixed topology has two
dual-transport OSDs and one TCP-only OSD. The JuiceFS parallel-read tests
passed with the historical 128 MiB DMA payload pool; a 5 MiB smoke-test
configuration returned status 8 under concurrent reads. Neither run changes
the product defaults.

The filesystem test is not a FUSE mount or a background slice-reclamation
test; the RDMA run logged unsupported asynchronous slice-deletion messages.

In a separate TCP/AIO run, all three OSDs were killed after the Mutable and
Immutable writes and an Immutable delete were acknowledged. After restarting
from the original disks, with the original Monitor data, both payloads matched
and the deleted object remained unreadable and could not be recreated. The
first Mutable probe exhausted four retries while the PG lacked a Raft leader;
the next invocation succeeded. A Monitor PG state of `active` is not proof
that the Raft election has completed. The retry budget is caller-configured;
this experiment does not establish transparent single-call recovery during
election.

`TestLiveMutableCachedLeaderFailover` separately killed the actual cached
leader in a three-replica TCP/AIO cluster. The same client recovered the
acknowledged contents on its second read call. Read and Stat may retry an
ambiguous transport outcome after refreshing Mutable routing; writes and
deletes still do not replay ambiguous operations.
