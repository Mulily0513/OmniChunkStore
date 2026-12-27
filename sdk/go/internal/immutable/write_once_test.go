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
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

func BenchmarkImmutableWriteCosts(b *testing.B) {
	payload := make([]byte, maxChunkSize)
	crc := checksums(payload)
	native := NativeRequest(nativeTargets(1)[0], 1, datapb.NativeChunkRequest_PUT)
	native.Data, native.Crc32CLe = payload, crc
	for _, test := range []struct {
		name string
		run  func()
	}{
		{"crc32c", func() { _ = checksums(payload) }},
		{"sha256", func() { _ = sha256.Sum256(payload) }},
		{"marshal", func() { _, _ = proto.Marshal(native) }},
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

func TestNativeRouteRefreshPolicy(t *testing.T) {
	for _, test := range []struct {
		name    string
		err     error
		refresh bool
	}{
		{"busy", &status.StatusError{Status: status.StatusRetryLater}, false},
		{"initializing", &status.StatusError{Status: status.StatusPGInitializing}, false},
		{"connection", transport.ErrConnect, false},
		{"unknown outcome", &transport.UnknownOutcomeError{Cause: errors.New("ACK lost")}, false},
		{"unknown wrapping transport error", &transport.UnknownOutcomeError{Cause: transport.ErrNoEndpoint}, false},
		{"deadline", context.DeadlineExceeded, false},
		{"not sent", datardma.ErrNotSent, false},
		{"missing endpoint", transport.ErrNoEndpoint, true},
		{"route miss", &status.StatusError{Status: status.StatusPGRouteMiss}, true},
		{"OSD down", &status.StatusError{Status: status.StatusOSDDown}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := fmt.Errorf("replica: %w", test.err)
			if !RetryNative(err) || RefreshNativeRoute(err) != test.refresh {
				t.Fatalf("retry=%v refresh=%v for %v", RetryNative(err), RefreshNativeRoute(err), err)
			}
		})
	}
}

func TestReplicateNativeKeepsRouteMissUnlessFailureIsTerminal(t *testing.T) {
	busy := &status.StatusError{Status: status.StatusRetryLater}
	miss := &status.StatusError{Status: status.StatusPGRouteMiss}
	terminal := errors.New("allocated ID conflicts with existing data")
	for _, last := range []error{nil, terminal} {
		failures := []error{busy, miss, last}
		want := error(miss)
		if last != nil {
			want = last
		}
		err := ReplicateNative(context.Background(), nativeTargets(1), func(_ context.Context, target routing.Target) error {
			return failures[target.OSDID-1]
		})
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
}

func TestAbandonedIDClassifiesAllReplicaOutcomes(t *testing.T) {
	terminal := errors.New("local rejection")
	for _, test := range []struct {
		name      string
		placement error
		replicas  [3]error
		want      error
		mayHave   bool
		conflict  bool
	}{
		{name: "placement failure", placement: terminal, want: terminal},
		{name: "none sent", replicas: [3]error{transport.ErrConnect, datardma.ErrNotSent, transport.ErrNoEndpoint}, want: transport.ErrNoEndpoint},
		{name: "partial success", replicas: [3]error{nil, transport.ErrConnect, terminal}, want: terminal, mayHave: true},
		{name: "unknown wraps pre-send cause", replicas: [3]error{&transport.UnknownOutcomeError{Cause: transport.ErrConnect}, transport.ErrConnect, terminal}, want: terminal, mayHave: true},
		{name: "occupied ID", replicas: [3]error{terminal, status.ErrConflict, transport.ErrConnect}, want: status.ErrConflict, mayHave: true, conflict: true},
		{name: "tombstoned ID", replicas: [3]error{transport.ErrConnect, status.ErrDeleted, terminal}, want: status.ErrDeleted, mayHave: true, conflict: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var events []AbandonedID
			id, _, err := WriteOnce(context.Background(), 2, nil, 1,
				func(context.Context) (uint64, error) { return 73, nil },
				func(context.Context, uint64) ([]routing.Target, error) { return nativeTargets(73), test.placement },
				nil,
				func(_ context.Context, target routing.Target, _ *datapb.NativeChunkRequest) error {
					if test.placement != nil {
						t.Error("placement failure must not submit data")
					}
					return test.replicas[target.OSDID-1]
				}, func(checksum func()) { checksum() }, func(event AbandonedID) { events = append(events, event) }, nil)
			if id != 0 || !errors.Is(err, test.want) || len(events) != 1 {
				t.Fatalf("id=%d err=%v events=%+v", id, err, events)
			}
			event := events[0]
			if event.PoolID != 2 || event.ChunkID != 73 || !errors.Is(event.Err, test.want) ||
				event.MayHaveData != test.mayHave || event.IDConflict != test.conflict {
				t.Fatalf("unexpected abandoned write: %+v", event)
			}
		})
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
			registered := make(map[uint64]bool)
			committed, retries, err := WriteOnce(context.Background(), 2, payload, 2,
				func(context.Context) (uint64, error) { id++; return id, nil },
				func(_ context.Context, id uint64) ([]routing.Target, error) { return nativeTargets(id), nil },
				func(_ context.Context, id uint64, targets []routing.Target) error {
					if registered[id] || len(targets) != 3 || targets[0].PGID != id%17 {
						t.Errorf("unexpected registration id=%d targets=%v", id, targets)
					}
					registered[id] = true
					return nil
				},
				func(_ context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
					mutex.Lock()
					defer mutex.Unlock()
					if !registered[request.ChunkId] {
						t.Errorf("sent PUT for unregistered ID %d", request.ChunkId)
					}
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
				}, func(checksum func()) { checksumPasses++; checksum() }, func(outcome AbandonedID) {
					abandoned++
					if outcome.PoolID != 2 || outcome.ChunkID != 1 || !outcome.MayHaveData || outcome.IDConflict {
						t.Errorf("unexpected abandoned write: %+v", outcome)
					}
				}, nil)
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

func TestWriteOnceStopsWhenRegistrationFails(t *testing.T) {
	want := context.DeadlineExceeded
	allocations := 0
	id, retries, err := WriteOnce(context.Background(), 2, []byte("payload"), 3,
		func(context.Context) (uint64, error) {
			allocations++
			return 42, nil
		},
		func(_ context.Context, id uint64) ([]routing.Target, error) { return nativeTargets(id), nil },
		func(_ context.Context, id uint64, targets []routing.Target) error {
			if id != 42 || len(targets) != 3 {
				t.Errorf("invalid attempt: id=%d targets=%v", id, targets)
			}
			return want
		},
		func(context.Context, routing.Target, *datapb.NativeChunkRequest) error {
			t.Error("replica PUT attempted after journal rejection")
			return nil
		}, func(checksum func()) { checksum() }, func(AbandonedID) { t.Error("reported an unsent write as abandoned") }, nil)
	if id != 0 || retries != 0 || allocations != 1 || !errors.Is(err, want) {
		t.Fatalf("id=%d retries=%d allocations=%d err=%v", id, retries, allocations, err)
	}
}

func TestWriteOnceCancellationStopsBeforeReplicaFanout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	allocated := 0
	id, retries, err := WriteOnce(ctx, 2, []byte("payload"), 4,
		func(context.Context) (uint64, error) { allocated++; return 42, nil },
		func(_ context.Context, id uint64) ([]routing.Target, error) {
			cancel()
			return nativeTargets(id), nil
		}, nil,
		func(context.Context, routing.Target, *datapb.NativeChunkRequest) error {
			t.Error("sent a replica request after the logical operation was canceled")
			return nil
		}, func(checksum func()) { checksum() }, func(event AbandonedID) {
			if event.ChunkID != 42 || event.MayHaveData {
				t.Errorf("canceled before send: %+v", event)
			}
		}, nil)
	if id != 0 || retries != 0 || allocated != 1 || !errors.Is(err, context.Canceled) || errors.Is(err, transport.ErrUnknownOutcome) {
		t.Fatalf("id=%d retries=%d allocated=%d err=%v", id, retries, allocated, err)
	}
}

func TestWriteOnceKeepsUncertaintyWhenRetryIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id, retries, err := WriteOnce(ctx, 2, []byte("payload"), 2,
		func(context.Context) (uint64, error) { return 42, nil },
		func(_ context.Context, id uint64) ([]routing.Target, error) { return nativeTargets(id), nil }, nil,
		func(_ context.Context, target routing.Target, _ *datapb.NativeChunkRequest) error {
			if target.OSDID == 1 {
				return context.DeadlineExceeded
			}
			return nil
		}, func(checksum func()) { checksum() }, func(value AbandonedID) {
			if !value.MayHaveData || !errors.Is(value.Err, transport.ErrUnknownOutcome) || !errors.Is(value.Err, context.DeadlineExceeded) {
				t.Errorf("wrong abandoned outcome: %+v", value)
			}
			cancel()
		}, nil)
	if id != 0 || retries != 0 || !errors.Is(err, transport.ErrUnknownOutcome) || !errors.Is(err, context.Canceled) {
		t.Fatalf("id=%d retries=%d err=%v", id, retries, err)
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
		id, retries, err := WriteOnce(context.Background(), 2, payload, 2,
			func(context.Context) (uint64, error) { return 1, nil },
			func(_ context.Context, id uint64) ([]routing.Target, error) { return nativeTargets(id), nil },
			nil,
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
			}, func(checksum func()) { checksum() }, func(AbandonedID) {}, nil)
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
