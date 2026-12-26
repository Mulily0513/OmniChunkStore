package immutable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

func quorumTargets(id uint64) []routing.Target {
	targets := nativeTargets(id)
	for index := range targets {
		targets[index].ImmutableCopies = 3
		targets[index].ImmutableWriteAcks = 2
	}
	return targets
}

func TestQuorumDrainsPrepareAndRequiresTwoCommits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	payload := []byte("immutable contents")
	thirdStarted := make(chan struct{})
	thirdDrained := make(chan struct{})
	committing := make(chan int32, 2)
	commitSecond := make(chan struct{})
	result := make(chan error, 1)
	var outcome AbandonedID
	go func() {
		result <- writeQuorum(ctx, quorumTargets(1), 1, payload, checksums(payload),
			func(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
				switch request.Operation {
				case datapb.NativeChunkRequest_PREPARE:
					if target.OSDID == 3 {
						close(thirdStarted)
						<-ctx.Done()
						if !bytes.Equal(request.Data, payload) {
							return errors.New("borrowed payload changed during prepare")
						}
						close(thirdDrained)
						return ctx.Err()
					}
					<-thirdStarted
					return nil
				case datapb.NativeChunkRequest_COMMIT:
					select {
					case <-thirdDrained:
					default:
						return errors.New("commit started before prepare drained")
					}
					if len(request.Data) != 0 || request.Length != uint64(len(payload)) ||
						!bytes.Equal(request.Crc32CLe, checksums(payload)) ||
						len(request.PreparedOsds) != 2 || request.PreparedOsds[0]+request.PreparedOsds[1] != 3 {
						return fmt.Errorf("invalid commit request: %v", request)
					}
					committing <- target.OSDID
					if target.OSDID == 2 {
						select {
						case <-commitSecond:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				default:
					return fmt.Errorf("unexpected operation %v", request.Operation)
				}
			}, &outcome)
	}()
	for index := 0; index < 2; index++ {
		select {
		case <-committing:
		case err := <-result:
			t.Fatalf("returned before both commits started: %v", err)
		case <-ctx.Done():
			t.Fatal("timed out waiting for commits")
		}
	}
	select {
	case err := <-result:
		t.Fatalf("returned without second durable commit: %v", err)
	default:
	}
	close(commitSecond)
	if err := <-result; err != nil || !outcome.MayHaveData {
		t.Fatalf("two durable commits must succeed, got %v (%+v)", err, outcome)
	}
}

func TestQuorumUnknownCommitRetriesWithNewRegisteredID(t *testing.T) {
	var next uint64
	var commits uint32
	var registered []uint64
	var abandoned []AbandonedID
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	id, retries, err := WriteOnce(ctx, 2, []byte("chunk"), 2,
		func(context.Context) (uint64, error) { return atomic.AddUint64(&next, 1), nil },
		func(_ context.Context, id uint64) ([]routing.Target, error) { return quorumTargets(id), nil },
		func(_ context.Context, id uint64, _ []routing.Target) error {
			registered = append(registered, id)
			return nil
		},
		func(_ context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
			if request.Operation == datapb.NativeChunkRequest_PREPARE {
				if target.OSDID == 3 {
					return transport.ErrNoEndpoint
				}
				return nil
			}
			atomic.AddUint32(&commits, 1)
			if request.ChunkId == 1 && target.OSDID == 2 {
				return &transport.UnknownOutcomeError{Cause: errors.New("lost COMMIT ACK")}
			}
			return nil
		}, func(checksum func()) { checksum() }, func(value AbandonedID) { abandoned = append(abandoned, value) }, nil)
	if id != 2 || retries != 1 || err != nil || commits != 4 || len(registered) != 2 || registered[0] != 1 || registered[1] != 2 ||
		len(abandoned) != 1 || abandoned[0].ChunkID != 1 || !abandoned[0].MayHaveData {
		t.Fatalf("id=%d retries=%d err=%v commits=%d registered=%v abandoned=%+v", id, retries, err, commits, registered, abandoned)
	}
}
