package immutable

import (
	"context"
	"errors"
	"testing"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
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
			result <- Replicate(ctx, targets, "chunk", []byte("payload"), false, "", 1,
				func(ctx context.Context, target routing.Target, request *datapb.ImmutableReplicaRequest) error {
					if request.TargetOsd != target.OSDID || request.Epoch != Epoch || request.Operation != datapb.ImmutableReplicaRequest_PUT {
						t.Errorf("unexpected replica request: %+v", request)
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
