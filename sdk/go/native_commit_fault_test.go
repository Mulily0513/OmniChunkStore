package omnistore

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

type dropCommitACKBackend struct {
	transport.Backend
	first   atomic.Uint64
	commits atomic.Int32
	armDir  string
	dropped chan string
}

func (backend *dropCommitACKBackend) PreparePayload(data []byte) transport.PreparedPayload {
	if native, ok := backend.Backend.(interface {
		PreparePayload([]byte) transport.PreparedPayload
	}); ok {
		return native.PreparePayload(data)
	}
	return nil
}

func (backend *dropCommitACKBackend) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	err := backend.Backend.CallProto(ctx, address, service, method, request, response)
	command, ok := request.(*datapb.NativeChunkRequest)
	if !ok || command.GetOperation() != datapb.NativeChunkRequest_OWNED_COMMIT || command.GetChunkId() != backend.first.Load() {
		return err
	}
	if backend.armDir != "" && errors.Is(err, context.DeadlineExceeded) {
		backend.dropped <- address
		return err
	}
	if err != nil {
		return err
	}
	reply, ok := response.(*datapb.NativeChunkReply)
	if ok && reply.GetState() == 0 && backend.commits.Add(1) == 1 && backend.armDir == "" {
		backend.dropped <- address
		reply.Reset()
		return &transport.UnknownOutcomeError{Cause: errors.New("injected loss of successful OWNED_COMMIT response")}
	}
	return nil
}

func (backend *dropCommitACKBackend) arm(attempt NativeWriteAttempt) error {
	if !backend.first.CompareAndSwap(0, uint64(attempt.Ref.ChunkID)) || backend.armDir == "" {
		return nil
	}
	return os.WriteFile(backend.marker(attempt.Ref.ChunkID), nil, 0600)
}

func (backend *dropCommitACKBackend) marker(id ChunkID) string {
	return filepath.Join(backend.armDir, strconv.FormatUint(uint64(id), 10))
}

func TestLiveQuorumLostRDMACommitACK(t *testing.T) {
	if os.Getenv("OMNISTORE_QUORUM_TEST_DROP_COMMIT_ACK") != "1" {
		t.Skip("requires an isolated RDMA Immutable 3/2 cluster")
	}
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if monitor == "" || err != nil || pool == 0 || liveHeavyweightTransport() != "rdma" {
		t.Fatal("requires an isolated RDMA monitor and 3/2 pool ID")
	}
	armDir := os.Getenv("OMNISTORE_QUORUM_TEST_COMMIT_ACK_MARKERS")
	for retries, name := range []string{"no-retry", "fresh-id-retry"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			const requestTimeout = 3 * time.Second
			public, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: "rdma", MaxRetries: retries, RequestTimeout: requestTimeout})
			if err != nil {
				t.Fatal(err)
			}
			defer public.Close()
			sdk := public.(*nativeClient)
			original := sdk.base.transport
			defer original.Close()
			rdma, err := datardma.New(requestTimeout)
			if err != nil {
				t.Fatal(err)
			}
			fault := &dropCommitACKBackend{Backend: rdma, dropped: make(chan string, 3), armDir: armDir}
			sdk.base.transport = transport.NewDataRPC(nil, fault)
			payload := []byte("durable quorum payload with one lost COMMIT response")
			var attempts []NativeWriteAttempt
			ref, err := sdk.PutChunkWithIntent(ctx, pool, payload, func(ctx context.Context, attempt NativeWriteAttempt) error {
				targets, err := sdk.place(ctx, attempt.Ref, "native_put")
				if err != nil {
					return err
				}
				if len(targets) != 3 || targets[0].ImmutableCopies != 3 || targets[0].ImmutableWriteAcks != 2 || targets[0].Erasure.Supported() {
					t.Fatal("the fault test requires Immutable Replication(3,2)")
				}
				for _, target := range targets {
					request := immutable.NativeRequest(target, uint64(attempt.Ref.ChunkID), datapb.NativeChunkRequest_STAT)
					for {
						var reply datapb.NativeChunkReply
						if err := sdk.base.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_native_chunk", request, &reply); err != nil {
							return err
						}
						if reply.GetState() == -int32(syscall.ENOENT) {
							break
						}
						if reply.GetState() != -int32(syscall.EAGAIN) {
							t.Fatalf("expected fresh ID on OSD %d, got state %d", target.OSDID, reply.GetState())
						}
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-time.After(100 * time.Millisecond):
						}
					}
				}
				attempts = append(attempts, attempt)
				return fault.arm(attempt)
			})
			expectedReplies := int32(2)
			if armDir != "" {
				expectedReplies = 1
			}
			if len(attempts) != retries+1 || fault.commits.Load() != expectedReplies || len(fault.dropped) != 1 {
				t.Fatalf("expected %d COMMIT replies, one lost ACK and %d intents: replies=%d lost=%d intents=%d write=%v",
					expectedReplies, retries+1, fault.commits.Load(), len(fault.dropped), len(attempts), err)
			}
			first := attempts[0]
			if armDir != "" {
				if _, markerErr := os.Stat(fault.marker(first.Ref.ChunkID)); !errors.Is(markerErr, os.ErrNotExist) {
					t.Fatalf("the RDMA server did not consume the drop marker: %v", markerErr)
				}
				t.Logf("RDMA reply suppressed before SEND for chunk %d", first.Ref.ChunkID)
			}
			if retries == 0 {
				if !errors.Is(err, ErrUnknownOutcome) || ref != (NativeChunkRef{}) {
					t.Fatalf("lost ACK must not publish a reference: ref=%+v err=%v", ref, err)
				}
			} else if err != nil || ref != attempts[1].Ref || ref == first.Ref || attempts[1].AttemptID == first.AttemptID {
				t.Fatalf("retry must publish only a fresh ID and intent: ref=%+v err=%v", ref, err)
			}
			targets, err := sdk.place(ctx, first.Ref, "native_read")
			if err != nil {
				t.Fatal(err)
			}
			select {
			case address := <-fault.dropped:
				verified := false
				for _, target := range targets {
					for _, endpoint := range target.Endpoints {
						if endpoint.Transport != transport.RDMA || net.JoinHostPort(endpoint.Address, strconv.Itoa(int(endpoint.Port))) != address {
							continue
						}
						target.Endpoints = []transport.Endpoint{endpoint}
						request := immutable.NativeRequest(target, uint64(first.Ref.ChunkID), datapb.NativeChunkRequest_READ)
						request.Length = uint64(len(payload))
						var reply datapb.NativeChunkReply
						if err := sdk.call(ctx, target, request, &reply, "native_read", "read"); err != nil || !bytes.Equal(reply.Data, payload) {
							t.Fatalf("OSD %d with suppressed ACK did not serve committed bytes: %v", target.OSDID, err)
						}
						verified = true
					}
				}
				if !verified {
					t.Fatal("could not resolve the OSD whose ACK was suppressed")
				}
			default:
				t.Fatal("no successful COMMIT ACK was suppressed")
			}
			for repeat := 0; repeat < 2; repeat++ {
				if err := sdk.ReclaimChunkAttempt(ctx, first); err != nil {
					t.Fatal(err)
				}
			}
			verifyLiveReclaimFence(t, ctx, sdk, first, payload)
			if retries != 0 {
				data := make([]byte, len(payload))
				if count, err := sdk.ReadAt(ctx, ref, 0, data); err != nil || count != len(payload) || !bytes.Equal(data, payload) {
					t.Fatalf("reclaim of abandoned ID affected the published retry: bytes=%d err=%v", count, err)
				}
				if err := sdk.DeleteChunk(ctx, ref); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
