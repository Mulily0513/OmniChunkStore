# Immutable client replication: protocol proposal

This is a design draft, not a description of a deployed protocol. The existing
Primary coordinates PREPARE and PUBLISH; PREPARED records are not readable.
The replacement must preserve this visibility rule and durable tombstones.

## Candidate decision model

- Key the decision by pool, PG and object ID. Store the placement epoch,
  content length and digest with the decision; identical retries reuse it.
- Use the existing control-plane etcd for a compare-and-set decision, not for
  payload transfer. Reserve one content identity before sending data directly
  to replicas. Do not treat durable replica receipts as a decision.
- For the initial mode, require durable receipts from every authoritative
  member before transitioning the reservation to committed. A committed
  decision cannot switch digest. An obsolete placement cannot commit.
- Project committed decisions onto durable PUBLISHED replica records. Success
  in the initial mode waits for every member to persist that projection.
- Serialize deletion with the same decision key. A durable tombstone is
  terminal and must fence delayed publish, retry and repair.
- Recover reservations and committed decisions without the original client:
  reconcile durable receipts and finish publication only for the committed
  identity. Any abandonment protocol must fence delayed requests before reuse.
- Reads must not return a stale published copy after deletion. Until a safe
  local-read fence is proven, do not enable replica fallback on local state alone.
