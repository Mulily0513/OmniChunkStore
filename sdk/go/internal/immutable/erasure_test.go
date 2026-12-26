package immutable

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/ec"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
)

func erasureTargets(scheme ec.Scheme) []routing.Target {
	targets := make([]routing.Target, scheme.Data+scheme.Parity)
	for slot := range targets {
		targets[slot] = routing.Target{PoolID: 1, PGID: 9, OSDID: int32(100 - slot), Immutable: true, Erasure: scheme}
	}
	return targets
}

func TestErasureWirePhasesAndRangeRecovery(t *testing.T) {
	for _, scheme := range []ec.Scheme{{Data: 2, Parity: 1}, {Data: 4, Parity: 2}, {Data: 8, Parity: 2}} {
		targets := erasureTargets(scheme)
		payload := bytes.Repeat([]byte("abcDEFGHijklmnopqrstuvwxyz"), scheme.Data+1)
		var mutex sync.Mutex
		prepared := make(map[int32]*datapb.NativeChunkRequest)
		committed := make(map[int32]bool)
		ctx := context.Background()
		var encoded, decoded int
		observeEncode := func(_ time.Duration, err error) {
			if err != nil || len(prepared) != 0 {
				t.Fatal("encode must complete successfully before prepare")
			}
			encoded++
		}
		observeDecode := func(_ time.Duration, err error) {
			if err != nil {
				t.Fatal(err)
			}
			decoded++
		}
		err := WriteErasure(ctx, scheme, targets, 42, payload,
			func(_ context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
				mutex.Lock()
				defer mutex.Unlock()
				slot := int(request.Fragment.Slot)
				if slot >= len(targets) || targets[slot].OSDID != target.OSDID || request.ChunkId != 42 ||
					request.Fragment.OriginalSize != uint32(len(payload)) {
					t.Errorf("incorrect slot or identity: %v", request)
				}
				switch request.Operation {
				case datapb.NativeChunkRequest_PREPARE:
					if !bytes.Equal(request.Crc32CLe, checksums(request.Data)) || len(request.PreparedOsds) != 0 {
						t.Error("invalid fragment PREPARE")
					}
					prepared[target.OSDID] = request
				case datapb.NativeChunkRequest_COMMIT:
					original := prepared[target.OSDID]
					if len(prepared) != len(targets) || len(request.PreparedOsds) != len(targets) || len(request.Data) != 0 ||
						original == nil || request.Length != uint64(len(original.Data)) || !bytes.Equal(request.Crc32CLe, original.Crc32CLe) {
						t.Error("COMMIT was not fenced by all durable fragments")
					}
					for index, member := range request.PreparedOsds {
						if member != targets[index].OSDID {
							t.Error("invalid COMMIT evidence")
						}
					}
					committed[target.OSDID] = true
				default:
					t.Error("unexpected EC operation")
				}
				return nil
			}, nil, observeEncode)
		if err != nil || len(committed) != len(targets) || encoded != 1 {
			t.Fatalf("EC %v: committed %d fragments, %v", scheme, len(committed), err)
		}
		var failedSlots, wrongIdentity int
		var dataSlots []uint32
		call := func(_ context.Context, target routing.Target, request *datapb.NativeChunkRequest) (*datapb.NativeChunkReply, error) {
			stored := prepared[target.OSDID]
			fragment := *stored.Fragment
			if int(fragment.Slot) < failedSlots {
				return nil, &status.StatusError{Status: status.StatusNotFound}
			}
			reply := &datapb.NativeChunkReply{Size_: uint32(len(stored.Data)), Fragment: &fragment}
			if request.Operation == datapb.NativeChunkRequest_READ {
				dataSlots = append(dataSlots, fragment.Slot)
				reply.Data = stored.Data[request.Offset : request.Offset+request.Length]
				if int(fragment.Slot) == wrongIdentity {
					fragment.ContentId = make([]byte, 32)
				}
			}
			return reply, nil
		}
		wrongIdentity = -1
		fragmentSize := int((len(payload) + scheme.Data - 1) / scheme.Data)
		start := fragmentSize - 3
		result, err := ReadErasure(ctx, scheme, targets, 42, uint64(start), 9, call, observeDecode)
		if err != nil || !bytes.Equal(result, payload[start:start+9]) || len(dataSlots) != 2 || dataSlots[0] != 0 || dataSlots[1] != 1 || decoded != 0 {
			t.Fatalf("EC %v: healthy read %q visited %v: %v", scheme, result, dataSlots, err)
		}
		failedSlots = scheme.Parity
		result, err = ReadErasure(ctx, scheme, targets, 42, uint64(start), 9, call, observeDecode)
		if err != nil || !bytes.Equal(result, payload[start:start+9]) || decoded != 1 {
			t.Fatalf("EC %v: degraded read %q: %v", scheme, result, err)
		}
		wrongIdentity = len(targets) - 1
		if _, err := ReadErasure(ctx, scheme, targets, 42, uint64(start), 9, call, nil); !errors.Is(err, status.ErrCorrupt) {
			t.Fatalf("EC %v: accepted wrong identity: %v", scheme, err)
		}
		wrongIdentity, failedSlots = -1, scheme.Parity+1
		var wire *status.StatusError
		if _, err := ReadErasure(ctx, scheme, targets, 42, 0, 9, call, nil); !errors.As(err, &wire) || wire.Status != status.StatusRetryLater {
			t.Fatalf("EC %v: partial presence must not become NotFound: %v", scheme, err)
		}
	}
}

func TestErasureFailureRequiresAllDurableACKs(t *testing.T) {
	scheme := ec.Scheme{Data: 4, Parity: 2}
	targets := erasureTargets(scheme)
	for _, failure := range []datapb.NativeChunkRequest_Operation{datapb.NativeChunkRequest_PREPARE, datapb.NativeChunkRequest_COMMIT} {
		var mutex sync.Mutex
		var prepares, commits int
		var abandoned AbandonedID
		err := WriteErasure(context.Background(), scheme, targets, 41, []byte("new chunk"),
			func(_ context.Context, _ routing.Target, request *datapb.NativeChunkRequest) error {
				mutex.Lock()
				defer mutex.Unlock()
				if request.Operation == datapb.NativeChunkRequest_PREPARE {
					prepares++
				} else {
					commits++
				}
				if request.Operation == failure && request.Fragment.Slot == 0 {
					return context.DeadlineExceeded
				}
				return nil
			}, &abandoned, nil)
		wantCommits := 0
		if failure == datapb.NativeChunkRequest_COMMIT {
			wantCommits = len(targets)
		}
		if !errors.Is(err, context.DeadlineExceeded) || prepares != len(targets) || commits != wantCommits || !abandoned.MayHaveData {
			t.Fatalf("%v: prepares %d, commits %d, abandoned %+v: %v", failure, prepares, commits, abandoned, err)
		}
	}
	targets[1].OSDID = targets[0].OSDID
	if ValidateErasureTargets(scheme, targets) == nil {
		t.Fatal("accepted duplicate EC target")
	}
}

func TestWriteOnceRegistersErasureBeforeSending(t *testing.T) {
	targets := erasureTargets(ec.Scheme{Data: 2, Parity: 1})
	registered := false
	id, retries, err := WriteOnce(context.Background(), 1, []byte("EC payload"), 1,
		func(context.Context) (uint64, error) { return 52, nil },
		func(context.Context, uint64) ([]routing.Target, error) { return targets, nil },
		func(_ context.Context, id uint64, ordered []routing.Target) error {
			registered = id == 52 && ordered[0].OSDID == targets[0].OSDID
			return nil
		}, func(_ context.Context, _ routing.Target, request *datapb.NativeChunkRequest) error {
			if !registered || request.Fragment == nil || request.Operation == datapb.NativeChunkRequest_PUT {
				t.Error("sent a fragment before registration or used the replication RPC")
			}
			return nil
		}, func(func()) { t.Error("unexpected replicated payload CRC pass") },
		func(outcome AbandonedID) { t.Errorf("unexpected abandoned ID: %+v", outcome) }, nil)
	if err != nil || id != 52 || retries != 0 {
		t.Fatalf("write-once EC result: %d, %d, %v", id, retries, err)
	}
}
