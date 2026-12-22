# Immutable Pool

Create an Immutable Pool with exactly three replicas. The model cannot be changed after creation.

```sh
omnistorectl --monitor <monitor>:3333 pool create \
  --name immutable --mode immutable --pg-count 8 --pg-size 3
```

See [Heavyweight Client](architecture/heavyweight-client.md) for architecture and [Immutable replication](architecture/immutable-replication.md) for durable ACKs, verified range reads, weak visibility, deletion and recovery. `PutChunk` accepts zero to 4 MiB of stored bytes; `WriteAt` is unsupported. SDK API and short-read semantics are unchanged. New-format objects use CRC32C range verification; legacy SHA-256 object records remain readable through full-object verification. Unsupported PG and object formats fail closed and are not automatically migrated.

## JuiceFS COW

`JuiceFS FS/VFS → CachedStore → object/omnistore.go → ImmutableChunkStore.PutChunk` writes new data under new IDs. JuiceFS metadata, not the SDK, controls which Chunk IDs a file exposes. An incomplete Put can leave physical replicas, but is not proof of a completed file write. Reads of a referenced Chunk can fail over to another member. The filesystem's garbage collector must supply authoritative orphan/deletion decisions; do not infer them from SDK `List` or a storage timeout.

Use a unique namespace per filesystem and a fresh namespace after reformatting; JuiceFS may restart its slice ID generator. Do not retry an uncertain Put with newly generated ciphertext under the same ID. The 4 MiB limit applies after compression or encryption. Mutable fallback, general object overwrite, multipart object uploads, and mutable sync checkpoints are outside this adapter contract.
