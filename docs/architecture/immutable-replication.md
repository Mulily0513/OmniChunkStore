# Immutable replication

An Immutable PG has fixed membership and a metadata-only Decision Raft group.
The group and local object store run on the owning OSD Shard. The SDK sends
payload directly to the replicas; payload is not included in the decision log.

| Owner | State |
| --- | --- |
| Monitor | Pool mode, placement, endpoints and configured MinCopy |
| SDK | Per-operation payload, identity, retry and routing state |
| Decision Raft | Reserved identity, commit, pending publication, delete intent and tombstone |
| Replica | Local payload, checksum, size, and durable Prepared/Published/Deleted record |

## Put and publication

1. The SDK resolves the Immutable PG and its leader and reserves the chunk ID,
   epoch, size and SHA-256 through Decision Raft.
2. The SDK sends Prepare to each placed replica. A replica validates the
   reservation and checksum, flushes data, then persists and flushes its
   Prepared record. A Prepare acknowledgment alone does not make data visible.
3. The leader verifies durable matching records against the authoritative PG
   membership and applies Commit through Raft only when MinCopy is met. A
   client-provided count cannot authorize a commit.
4. The SDK waits for publication on the active leader. The committed decision
   retains pending members; background work resumes on the next leader,
   including copying missing payload from a verified source and publishing it.

## Read, list and delete

- The leader serves a read only for a matching committed, published local
  record. It validates the checksum of payload before returning bytes. `Stat`
  and `ListChunks` use the leader’s decision and local publication state.
- A backup read is provisional. The SDK hashes the full payload and asks the
  current lease-valid Decision Raft leader to validate the identity and
  visibility before returning the requested range. A concurrent delete can
  invalidate the result at that validation point.
- Delete applies a durable Raft intent before reporting success. Publication
  and new Prepare are fenced. Replicas persist tombstones before reclaiming
  payload, and Raft tracks pending replica acknowledgments for recovery.

## Startup and failure boundaries

Fresh PG bootstrap persists the partition configuration with a pending marker,
creates the Decision Raft log and persists Raft membership before clearing the
marker and serving requests. Recovery can finish an interrupted bootstrap, but
an active PG with a missing Decision Raft log fails closed. This is crash
recovery for the current format, not a way to import an earlier pool. Recovery
of active PGs restores durable decisions and pending duties from local storage.

Immutable membership changes and pool retirement are outside this protocol;
they require explicit safety barriers before support can be added.
