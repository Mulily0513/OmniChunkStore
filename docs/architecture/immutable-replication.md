# Immutable replication V1

Immutable is a create-only backing store for JuiceFS COW. Each Chunk ID is globally unique, has one legal writer and never gets reused. Retry using the original bytes. File overwrites allocate new IDs. There is no independent atomic object publication: a failed Put or Delete can leave effects on only some replicas. If two different payloads race for the same ID in violation of this contract, different replicas may keep different values; no two such writes can both succeed, and neither is guaranteed to win.

## Data Path

- **Placement:** The SDK maps Chunk ID to PG and resolves the PG's three distinct members from a single cached map. Unreachable members are not removed from the required set. The OSD validates the fixed epoch, request target and local PG. The map's `active` state reflects placement and OSD health, not durable acknowledgement of local PG setup.
- **Put:** The SDK sends the same data and SHA-256 concurrently to all three members. Each OSD serializes conflicting local operations. A duplicate with the same digest and size verifies the existing bytes; a different identity returns conflict. A new copy writes payload, flushes data, persists the local `LIVE` record, then flushes metadata before ACK. The SDK returns success only after every member ACKs. Any missing, failed or unknown response is not success.
- **Read and Stat:** Try current members in turn, including after a replica reports absence or corruption. Read checks the full Chunk digest before returning any requested range. Stat checks local record metadata, not payload bytes. Global absence requires all three members to report absence; otherwise an unavailable or corrupt result is distinguishable. Read and Stat may see a partial Put or a surviving copy during a partial Delete.
- **List:** Read one available page per PG, then merge by key as for Mutable. A fallback can select a different replica on a subsequent page. It is not a distributed snapshot, commit proof or authoritative orphan inventory.
- **Delete:** Broadcast to all three members. Each stamps a durable tombstone even for a missing ID, then reclaims and flushes payload storage while retaining the tombstone. A crash between those steps cannot revive that replica; a retry completes pending reclaim. Return success only after all three ACK. A tombstone rejects all late writes on that member; after a successful Delete this holds on every member.

## Recovery And Ownership

`pg/immutable/recovery.cc` restores the PG configuration and blob index on the original members. The local Chunk record owns state, digest, length and epoch. Blobs without a local record are incomplete, not visible, and can be completed by replay. A safe repair is a replay by the caller that knows the original Chunk ID and bytes and still owns that live Chunk: matching replicas may repair corrupt bytes and missing replicas may install the data; tombstones always win locally. There is no automatic copy-from-survivor repair, which could interfere with a partially completed Delete. A caller that has retired an ID must retry Delete, not Put. Unfinished writes require authoritative upper-layer GC or another explicit safe reclamation decision; age alone is not sufficient.

V1 supports process restarts on the same disks. Membership changes, pool deletion, permanent disk replacement, automatic rebalancing, and degraded writes are unsupported. Immutable PG configuration uses a new explicit format marker. Old configs and Decision Raft log blobs are rejected during recovery, without migration or formatting. Mutable disk and replication paths are unaffected.

A local record sync or flush error fences the affected PG until restart. This prevents a retry from treating an in-memory `LIVE` record as durable or reclaiming data before its tombstone is durable.

Future MinCopy and Chasing require a durable owner for unfinished replication and a visibility/repair contract. Future membership changes require a persisted new epoch, fencing the old configuration, and validation before a new member serves reads. V1 does not implement those mechanisms in advance.
