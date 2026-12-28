//go:build integration

package omnistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"syscall"
	"testing"

	"github.com/gogo/protobuf/proto"
	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
)

func directPGCall(t *testing.T, ctx context.Context, backend transport.Backend, endpoint, method string, req, reply proto.Message) {
	t.Helper()
	if err := backend.CallProto(ctx, endpoint, dataRPCService, method, req, reply); err != nil {
		t.Fatalf("%s at %s: %v", method, endpoint, err)
	}
}

func checkMutablePGShards(t *testing.T, ctx context.Context, backend transport.Backend, pool uint64, record multiPGRecord, payload []byte, osds []multiPGOSD, shard int) {
	t.Helper()
	const (
		pgNotLeader = -135
		pgNotFound  = -144
	)
	request := &datapb.ReadRequest{PoolId: pool, PgId: record.PG, ObjectName: []byte(record.Key), Length: uint64(len(payload))}
	read := func(endpoint string) *datapb.ReadReply {
		var reply datapb.ReadReply
		directPGCall(t, ctx, backend, endpoint, "process_read", request, &reply)
		return &reply
	}
	var leader string
	for _, osd := range osds {
		right, wrong := osd.endpoint(t, shard), osd.endpoint(t, (shard+1)%len(osd.Shards))
		if reply := read(right); reply.State == 0 && bytes.Equal(reply.Data, payload) && leader == "" {
			leader = right
		} else if reply.State != pgNotLeader || len(reply.Data) != 0 {
			t.Fatalf("OSD %d owning shard: state=%d, payload matches=%v", osd.ID, reply.State, bytes.Equal(reply.Data, payload))
		}
		if reply := read(wrong); reply.State != pgNotFound || len(reply.Data) != 0 {
			t.Fatalf("OSD %d wrong shard read: state=%d, bytes=%d", osd.ID, reply.State, len(reply.Data))
		}
		write := &datapb.WriteRequest{PoolId: pool, PgId: record.PG, ObjectName: []byte(record.Key), Data: []byte("wrong-shard")}
		var reply datapb.WriteReply
		directPGCall(t, ctx, backend, wrong, "process_write", write, &reply)
		if reply.State != pgNotFound {
			t.Fatalf("OSD %d wrong shard write: state=%d", osd.ID, reply.State)
		}
		t.Logf("direct Mutable RPCs: pg=%d osd=%d owning_shard=%d read=1 wrong_shard=%d rejected=2", record.PG, osd.ID, shard, (shard+1)%len(osd.Shards))
	}
	if leader == "" {
		t.Fatal("no owning shard served the leader read")
	}
	if reply := read(leader); reply.State != 0 || !bytes.Equal(reply.Data, payload) {
		t.Fatalf("leader read after wrong-shard writes: state=%d, equal=%v", reply.State, bytes.Equal(reply.Data, payload))
	}
}

func checkNativePGReplicas(t *testing.T, ctx context.Context, backend transport.Backend, client *nativeClient, record multiPGRecord, payload []byte, osds []multiPGOSD, shard int, probeWrong bool) {
	t.Helper()
	targets, err := client.place(ctx, record.Native, "native_read")
	if err != nil || len(targets) != len(osds) {
		t.Fatalf("native placement for %+v: %v, %v", record.Native, targets, err)
	}
	table := crc32.MakeTable(crc32.Castagnoli)
	for _, osd := range osds {
		targetIndex := -1
		for index, target := range targets {
			if target.OSDID == osd.ID {
				targetIndex = index
				break
			}
		}
		if targetIndex < 0 || targets[targetIndex].PGID != record.PG {
			t.Fatalf("unexpected native PG/OSD ownership: %+v", targets)
		}
		target := targets[targetIndex]
		right := osd.endpoint(t, shard)
		call := func(endpoint string, request *datapb.NativeChunkRequest) *datapb.NativeChunkReply {
			var reply datapb.NativeChunkReply
			directPGCall(t, ctx, backend, endpoint, "process_native_chunk", request, &reply)
			return &reply
		}
		read := immutable.NativeRequest(target, uint64(record.Native.ChunkID), datapb.NativeChunkRequest_READ)
		read.Length = uint64(len(payload))
		if probeWrong || record.Deleted {
			write := immutable.NativeRequest(target, uint64(record.Native.ChunkID), datapb.NativeChunkRequest_PUT)
			write.Data = []byte("conflicting-content")
			write.Crc32CLe = make([]byte, 4)
			binary.LittleEndian.PutUint32(write.Crc32CLe, crc32.Checksum(write.Data, table))
			if probeWrong && len(osd.Shards) > 1 {
				wrongShard := (shard + 1) % len(osd.Shards)
				wrong := osd.endpoint(t, wrongShard)
				if reply := call(wrong, read); reply.State != -int32(syscall.EAGAIN) || len(reply.Data) != 0 {
					t.Fatalf("OSD %d wrong shard native read: state=%d, bytes=%d", osd.ID, reply.State, len(reply.Data))
				}
				if reply := call(wrong, write); reply.State != -int32(syscall.EAGAIN) {
					t.Fatalf("OSD %d wrong shard native put: state=%d", osd.ID, reply.State)
				}
				t.Logf("direct Immutable RPCs: pg=%d osd=%d wrong_shard=%d rejected=2", record.PG, osd.ID, wrongShard)
			}
			want := -int32(syscall.EEXIST)
			if record.Deleted {
				want = -int32(syscall.ESTALE)
			}
			if reply := call(right, write); reply.State != want {
				t.Fatalf("OSD %d repeated put: state=%d want=%d", osd.ID, reply.State, want)
			}
			t.Logf("direct Immutable RPCs: pg=%d osd=%d owning_shard=%d rejected_put=1 state=%d", record.PG, osd.ID, shard, want)
		}
		stat := immutable.NativeRequest(target, uint64(record.Native.ChunkID), datapb.NativeChunkRequest_STAT)
		info := call(right, stat)
		content := call(right, read)
		if record.Deleted {
			if !errors.Is(mapWireError(dataStateError("stat", info.State)), ErrNotFound) ||
				!errors.Is(mapWireError(dataStateError("read", content.State)), ErrNotFound) || len(content.Data) != 0 {
				t.Fatalf("OSD %d tombstone stat=%d read=%d data=%d", osd.ID, info.State, content.State, len(content.Data))
			}
		} else if info.State != 0 || info.GetSize_() != uint32(len(payload)) || content.State != 0 ||
			!bytes.Equal(content.Data, payload) || sha256.Sum256(content.Data) != record.Digest ||
			crc32.Checksum(content.Data, table) != crc32.Checksum(payload, table) {
			t.Fatalf("OSD %d stat state=%d size=%d read state=%d bytes=%d", osd.ID, info.State, info.GetSize_(), content.State, len(content.Data))
		}
		t.Logf("direct Immutable RPCs: pg=%d osd=%d shard=%d chunk=%d stat=1 read=1 deleted=%v", record.PG, osd.ID, shard, record.Native.ChunkID, record.Deleted)
	}
}
