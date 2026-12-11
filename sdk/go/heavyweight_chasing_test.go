package omnistore

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

type lostPrepareReply struct {
	transport.Backend
	object string
	lost   atomic.Int32
}

func (fault *lostPrepareReply) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	err := fault.Backend.CallProto(ctx, address, service, method, request, response)
	if err != nil {
		return err
	}
	replica, ok := request.(*datapb.ImmutableReplicaRequest)
	reply, hasReply := response.(*datapb.WriteReply)
	if ok && hasReply && replica.GetPhase() == datapb.ImmutableReplicaRequest_CLIENT_PREPARE &&
		string(replica.GetObjectName()) == fault.object && reply.GetState() == 0 {
		fault.lost.Add(1)
		reply.Reset()
		return &transport.UnknownOutcomeError{Cause: errors.New("test discarded successful durable prepare reply")}
	}
	return nil
}

type chasePublishGate struct {
	transport.Backend
	object          string
	target          string
	foregroundDone  <-chan struct{}
	publishAttempts atomic.Int32
	chaseArrived    chan struct{}
	chaseResult     chan int32
}

func (gate *chasePublishGate) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	replica, ok := request.(*datapb.ImmutableReplicaRequest)
	if !ok || address != gate.target || string(replica.GetObjectName()) != gate.object {
		return gate.Backend.CallProto(ctx, address, service, method, request, response)
	}
	if replica.GetPhase() == datapb.ImmutableReplicaRequest_CLIENT_PREPARE {
		select {
		case <-gate.foregroundDone:
		default:
			return &transport.UnknownOutcomeError{Cause: errors.New("test withheld foreground prepare")}
		}
	}
	if replica.GetPhase() != datapb.ImmutableReplicaRequest_CLIENT_PUBLISH {
		return gate.Backend.CallProto(ctx, address, service, method, request, response)
	}
	if gate.publishAttempts.Add(1) == 1 {
		return &transport.UnknownOutcomeError{Cause: errors.New("test withheld foreground publish")}
	}
	select {
	case gate.chaseArrived <- struct{}{}:
	default:
	}
	select {
	case <-gate.foregroundDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	err := gate.Backend.CallProto(ctx, address, service, method, request, response)
	if reply, ok := response.(*datapb.WriteReply); err == nil && ok {
		select {
		case gate.chaseResult <- reply.GetState():
		default:
		}
	}
	return err
}

func TestLiveImmutableClientChasing(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_CHASING") != "1" {
		t.Skip("requires an isolated TCP cluster with MinCopy below MaxCopy and Monitor repair disabled")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL")
	}
	public, err := New(Config{Monitors: []string{os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")}, DataTransport: "tcp"})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	sdk := public.(*client)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: "client-chasing-live"}
	deleteDuringChase := os.Getenv("OMNISTORE_IMMUTABLE_CHASING_DELETE") == "1"
	if deleteDuringChase {
		ref.ChunkID += "-delete"
	}
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, pool, ref.ChunkID)
	if err != nil || len(targets) != 3 || len(targets[0].Endpoints) != 1 || targets[0].Endpoints[0].Transport != transport.TCP {
		t.Fatalf("expected three TCP replicas: %v, %v", targets, err)
	}
	primary := targets[0]
	endpoint := primary.Endpoints[0]
	foregroundDone := make(chan struct{})
	gate := &chasePublishGate{
		Backend: datatcp.New(time.Second, time.Second, 0), object: ref.ChunkID,
		target: net.JoinHostPort(endpoint.Address, strconv.Itoa(int(endpoint.Port))), foregroundDone: foregroundDone,
		chaseArrived: make(chan struct{}, 1), chaseResult: make(chan int32, 4),
	}
	if err := sdk.transport.Close(); err != nil {
		t.Fatal(err)
	}
	sdk.transport = transport.NewDataRPC(gate, nil)
	payload := []byte("client chasing owns and publishes these bytes")
	if err := public.PutChunk(ctx, ref, payload); err != nil {
		t.Fatal(err)
	}
	request := &datapb.ReadRequest{PoolId: pool, PgId: primary.PGID, ObjectName: []byte(ref.ChunkID), Length: uint64(len(payload))}
	before := &datapb.ReadReply{}
	if err := sdk.transport.CallProto(ctx, primary.Endpoints, dataRPCService, "process_read", request, before); err != nil || before.GetState() == 0 {
		t.Fatalf("primary was already readable before Chasing: state=%d, %v", before.GetState(), err)
	}
	if deleteDuringChase {
		select {
		case <-gate.chaseArrived:
		case <-ctx.Done():
			t.Fatal("client Chasing did not reach the publish gate")
		}
		if err := public.Delete(ctx, ref); err != nil {
			t.Fatal(err)
		}
		close(foregroundDone)
		select {
		case state := <-gate.chaseResult:
			if state != -int32(syscall.EINVAL) {
				t.Fatalf("late Chasing publish was not rejected by the committed-decision check: %d", state)
			}
		case <-ctx.Done():
			t.Fatal("late Chasing publish did not return")
		}
		if _, err := public.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) {
			t.Fatalf("read after late Chasing publish: %v", err)
		}
		return
	}
	close(foregroundDone)
	for published := false; !published; {
		select {
		case state := <-gate.chaseResult:
			published = state == 0
		case <-ctx.Done():
			t.Fatal("client Chasing did not publish the primary")
		}
	}
	after := &datapb.ReadReply{}
	if err := sdk.transport.CallProto(ctx, primary.Endpoints, dataRPCService, "process_read", request, after); err != nil || after.GetState() != 0 || !bytes.Equal(after.GetData(), payload) {
		t.Fatalf("direct primary read after Chasing: state=%d, data=%q, %v", after.GetState(), after.GetData(), err)
	}
}
