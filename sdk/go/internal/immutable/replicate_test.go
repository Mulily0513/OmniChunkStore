package immutable

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

func TestReplicateWaitsForEveryMember(t *testing.T) {
	for _, fail := range []bool{false, true} {
		targets := []routing.Target{{OSDID: 1, Immutable: true}, {OSDID: 2, Immutable: true}, {OSDID: 3, Immutable: true}}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		started := make(chan int32, 3)
		last := make(chan struct{})
		result := make(chan error, 1)
		failure := errors.New("third replica did not acknowledge")
		go func() {
			_, err := Replicate(ctx, targets, "chunk", []byte("payload"), false, 1,
				func(ctx context.Context, target routing.Target, request *datapb.ImmutableReplicaRequest) error {
					if request.TargetOsd != target.OSDID || request.Epoch != Epoch || request.Operation != datapb.ImmutableReplicaRequest_PUT {
						t.Errorf("unexpected replica request: %+v", request)
					}
					if request.ChecksumFormat != checksumFormat || !bytes.Equal(request.Crc32CLe, checksums(request.Data)) || len(request.Sha256) != 32 {
						t.Errorf("replica %d missing integrity or identity metadata", target.OSDID)
					}
					started <- target.OSDID
					if target.OSDID != 3 {
						return nil
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-last:
						if fail {
							return failure
						}
						return nil
					}
				})
			result <- err
		}()
		seen := map[int32]bool{}
		for range targets {
			select {
			case node := <-started:
				seen[node] = true
			case <-ctx.Done():
				t.Error("replication did not dispatch to all three members concurrently")
			}
		}
		if len(seen) != 3 {
			t.Errorf("dispatched to %v", seen)
		}
		select {
		case err := <-result:
			cancel()
			t.Fatalf("returned before the third replica completed: %v", err)
		default:
		}
		close(last)
		err := <-result
		cancel()
		if (fail && !errors.Is(err, failure)) || (!fail && err != nil) {
			t.Fatalf("fail=%t: %v", fail, err)
		}
	}
}

func TestRejectDuplicateReplica(t *testing.T) {
	targets := []routing.Target{{OSDID: 1, Immutable: true}, {OSDID: 2, Immutable: true}, {OSDID: 2, Immutable: true}}
	if err := ValidateTargets(targets); err == nil {
		t.Fatal("accepted duplicate replica IDs")
	}
}

func TestFirstReplyDistinguishesAbsenceFromReplicaFailure(t *testing.T) {
	targets := []routing.Target{{OSDID: 1, Immutable: true}, {OSDID: 2, Immutable: true}, {OSDID: 3, Immutable: true}}
	missing := &status.StatusError{Status: status.StatusNotFound}
	for _, test := range []struct {
		name  string
		errs  [3]error
		want  error
		tries int
	}{
		{"absent everywhere", [3]error{missing, missing, missing}, missing, 2},
		{"absent and unreachable", [3]error{missing, transport.ErrNoEndpoint, missing}, transport.ErrNoEndpoint, 2},
		{"corrupt and unreachable", [3]error{transport.ErrNoEndpoint, status.ErrCorrupt, missing}, status.ErrCorrupt, 2},
		{"all corrupt", [3]error{status.ErrCorrupt, status.ErrCorrupt, status.ErrCorrupt}, status.ErrCorrupt, 2},
		{"backup succeeds", [3]error{missing, nil, transport.ErrNoEndpoint}, nil, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			count, err := FirstReply(context.Background(), targets, func(_ context.Context, target routing.Target) error {
				return test.errs[target.OSDID-1]
			})
			if count != test.tries || !errors.Is(err, test.want) {
				t.Fatalf("fallback retries=%d, error=%v; want %d, %v", count, err, test.tries, test.want)
			}
		})
	}
}
