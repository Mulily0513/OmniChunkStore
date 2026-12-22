package immutable

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

func BenchmarkImmutableWriteCosts(b *testing.B) {
	payload := make([]byte, maxChunkSize)
	crc := checksums(payload)
	legacy := &datapb.ImmutableReplicaRequest{PoolId: 2, TargetOsd: 1, Epoch: Epoch,
		ObjectName: []byte("perf-chunk"), Operation: datapb.ImmutableReplicaRequest_PUT,
		Data: payload, Sha256: make([]byte, sha256.Size), ChecksumFormat: checksumFormat, Crc32CLe: crc}
	native := NativeRequest(nativeTargets(1)[0], 1, datapb.NativeChunkRequest_PUT)
	native.Data, native.Crc32CLe = payload, crc
	for _, test := range []struct {
		name string
		run  func()
	}{
		{"crc32c", func() { _ = checksums(payload) }},
		{"sha256", func() { _ = sha256.Sum256(payload) }},
		{"marshal-v2", func() { _, _ = proto.Marshal(legacy) }},
		{"marshal-v3", func() { _, _ = proto.Marshal(native) }},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			for index := 0; index < b.N; index++ {
				test.run()
			}
		})
	}
}

func nativeTargets(id uint64) []routing.Target {
	return []routing.Target{
		{PoolID: 2, PGID: id % 17, OSDID: 1, Immutable: true},
		{PoolID: 2, PGID: id % 17, OSDID: 2, Immutable: true},
		{PoolID: 2, PGID: id % 17, OSDID: 3, Immutable: true},
	}
}

func TestWriteOnceReplicaFailures(t *testing.T) {
	for _, failures := range []int{0, 1, 2, 3} {
		t.Run(fmt.Sprint(failures), func(t *testing.T) {
			payload := []byte("write once payload")
			var id uint64
			var checksumPasses, abandoned int
			var mutex sync.Mutex
			var checksum *byte
			seen := make(map[[2]uint64]int)
			committed, retries, err := WriteOnce(context.Background(), payload, 2,
				func(context.Context) (uint64, error) { id++; return id, nil },
				func(_ context.Context, id uint64) ([]routing.Target, error) { return nativeTargets(id), nil },
				func(_ context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
					mutex.Lock()
					defer mutex.Unlock()
					key := [2]uint64{request.ChunkId, uint64(target.OSDID)}
					seen[key]++
					if checksum == nil {
						checksum = &request.Crc32CLe[0]
					}
					if &request.Crc32CLe[0] != checksum || &request.Data[0] != &payload[0] ||
						request.PgId != request.ChunkId%17 || request.Operation != datapb.NativeChunkRequest_PUT {
						t.Error("attempt must reuse the CRC and payload but route the new ID")
					}
					if request.ChunkId == 1 && int(target.OSDID) <= failures {
						return &transport.UnknownOutcomeError{Cause: errors.New("ACK lost")}
					}
					return nil
				}, func(checksum func()) { checksumPasses++; checksum() }, func(error) { abandoned++ })
			wantID := uint64(1)
			if failures > 0 {
				wantID++
			}
			if err != nil || committed != wantID || retries != int(wantID-1) || abandoned != retries || checksumPasses != 1 || len(seen) != int(wantID)*3 {
				t.Fatalf("id=%d retry=%d abandoned=%d checksum=%d attempts=%v err=%v", committed, retries, abandoned, checksumPasses, seen, err)
			}
			for key, calls := range seen {
				if calls != 1 {
					t.Errorf("submitted %v %d times", key, calls)
				}
			}
		})
	}
}

func TestWriteOnceWaitsForBorrowedBuffersAndReportsNoFailedID(t *testing.T) {
	payload := []byte("payload")
	reject := errors.New("new ID already exists")
	started := make(chan struct{})
	allowRead := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		id, retries, err := WriteOnce(context.Background(), payload, 2,
			func(context.Context) (uint64, error) { return 1, nil },
			func(_ context.Context, id uint64) ([]routing.Target, error) { return nativeTargets(id), nil },
			func(_ context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
				if target.OSDID == 1 {
					close(started)
					<-allowRead
					if string(request.Data) != "payload" {
						t.Error("payload released prematurely")
					}
					return context.DeadlineExceeded
				}
				return reject
			}, func(checksum func()) { checksum() }, func(error) {})
		if id != 0 || retries != 0 || !errors.Is(err, reject) {
			t.Errorf("id=%d retries=%d err=%v", id, retries, err)
		}
	}()
	<-started
	select {
	case <-finished:
		t.Error("returned before the outstanding replica finished using the payload")
	case <-time.After(20 * time.Millisecond):
	}
	close(allowRead)
	<-finished
	payload[0] = 'P'
}
