# Immutable client replication

## Ownership and states

Monitor owns the authoritative fixed placement and the decision per pool, PG
and object ID. The decision records the epoch, logical length and SHA-256
digest. Its etcd transitions are absent → reserved → committed, with a
terminal deleted state. A reservation pins the identity; identical retries
reuse it and different content conflicts. Payload never passes through etcd
or Monitor. The SDK path currently uses epoch 1, not dynamic membership.

Each OSD owns its local payload and record. A record is absent, prepared,
published or deleted. Prepare flushes payload before persisting and flushing
the record. Publish persists the visibility transition; a prepared record is
not returned as an ordinary object. The object lock serializes local replica
operations with readers. Tombstones remain after their payload is reclaimed.

## Write and visibility

1. The SDK resolves the authoritative replica set and reserves the identity.
2. It sends `CLIENT_PREPARE` directly to all members in parallel.
3. Monitor uses `VERIFY` against each member in the authoritative placement.
   Only matching durable records permit the etcd commit. Replica ACKs alone
   are not a commit decision.
4. The SDK publishes the committed identity at every member. Success requires
   all publish acknowledgements; effective MinCopy equals MaxCopy.

Ordinary read, stat and list still use existing primary routing. Backup reads
validate the committed identity with Monitor before returning secondary data.
A reader can resume publication of a committed identity if its prepared
payloads still exist; that procedure does not copy or reconstruct missing
payload. Existing published legacy objects can be retried with identical
content; unfinished legacy records are not adopted by the SDK protocol.

## Delete and recovery

Delete first persists a local tombstone on every member, including those
where the object is absent, and only then records deletion in Monitor. This
is not an atomic multi-replica operation: an interruption can leave partial
tombstones and the caller must retry. Local tombstones reject late prepares
and publications even before the Monitor tombstone is recorded.

Before commit, an interrupted create leaves a reservation and possibly
prepared replicas. They are not readable; the same payload can resume the
write. There is no safe automatic reservation expiry or identity reuse yet.
After commit, publication can be retried with the same identity without
rewriting payload. A lost response is not proof of failure; the transport
does not blindly replay a request whose outcome is unknown.

For an already committed identity, a same-content `PutChunk` retry can
restore a missing replica without creating a new commit decision. If the
primary returns NotFound and a secondary can serve the range, the SDK
checks the committed decision, reads the secondary's complete payload,
and verifies its SHA-256, size and requested range. It then repairs only
the primary using the existing durable Prepare/Publish operations, which
retain the local tombstone fence. The repair attempt has a one-second
deadline. If it fails, the verified data can still be returned after Monitor
confirms that the same identity remains committed.

`TestLiveImmutablePrimaryReadRepair` passed on three AIO OSDs in TCP,
Soft-RoCE, and mixed TCP/Soft-RoCE configurations with the actual primary
restored to a pre-write disk image and a second OSD offline.
The range read repaired the primary, and all three replicas verified the
committed identity after the offline OSD restarted.

Automatic missing-payload discovery and OSD-to-OSD repair, durable repair
handoff, Chasing after partial success and online membership changes remain
unimplemented. A repair design must validate committed digest and size,
resolve the authoritative epoch and membership, and serialize against
deletion so it cannot make a tombstoned identity visible. A durable handoff
must record the missing members in the same transaction as the commit
decision, not in a second write after acknowledgement. Completion must be
conditional on the same committed identity and epoch, and must follow
durable verification of the repaired member. Monitor owns this metadata;
the payload must move directly between OSDs. Do not enable
MinCopy below MaxCopy until repair handoff and fencing have been tested.

See [Heavyweight Client](heavyweight-client.md) for live validation and its
limits.
