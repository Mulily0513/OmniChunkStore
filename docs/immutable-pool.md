# Immutable Pool

Create an Immutable Pool with `--pg-size 1`, `2` or `3`. Every configured
replica must durably acknowledge writes and deletes. The pool mode and replica
count cannot be changed after creation. Existing Immutable pools stay at 3/3.
Use one replica only for data that can tolerate unavailability on OSD failure
and permanent loss if that replica is lost, such as a rebuildable cache.

```sh
omnistorectl --monitor <monitor>:3333 pool create \
  --name immutable --mode immutable --pg-count 8 --pg-size 3
```

See [Heavyweight Client](architecture/heavyweight-client.md) for architecture and [Immutable replication](architecture/immutable-replication.md) for durable ACKs, verified range reads, weak visibility, deletion and recovery. `PutChunk` accepts zero to 4 MiB of stored bytes; `WriteAt` is unsupported. Use `NewNative` to get allocator-owned numeric IDs and use
`ReadAt`, `StatChunk` and `DeleteChunk` with the returned reference. Immutable
reads verify CRC32C over the affected 32 KiB blocks. The old string-key RPC is
not available; legacy Immutable blobs fail recovery without migration or data
deletion. Mutable string-key operations are unchanged.

## JuiceFS COW

JuiceFS writes each storage Block through the numeric SDK and stores the
returned IDs in the Slice's BlockMap. JuiceFS metadata controls publication and
reference-aware deletion; neither the SDK nor the Monitor publishes files or
lists the Immutable pool. A failed Put may leave unpublished replicas and is
not a completed file write. A timeout does not make these replicas safe to
delete. Reads can fail over to another member. The 4 MiB limit applies to the
actual stored bytes, and there is no Mutable fallback.
