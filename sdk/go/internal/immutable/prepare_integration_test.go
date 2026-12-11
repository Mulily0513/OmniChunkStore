package immutable

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

func TestLiveRepairMissingReplica(t *testing.T) {
	phase := os.Getenv("OMNISTORE_IMMUTABLE_REPAIR_TEST_PHASE")
	if phase == "" {
		t.Skip("requires an isolated cluster and a restored pre-write replica disk")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Immutable pool ID")
	}
	dataRPC := transport.NewDataRPC(datatcp.New(time.Second, 5*time.Second, 0), nil)
	defer dataRPC.Close()
	routes, err := routing.New([]string{os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")}, dataRPC)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const object, epoch = "repair-live-object", 1
	payload := []byte("committed before one replica lost its local record")
	digest := sha256.Sum256(payload)
	targets, err := routes.ResolveImmutableReplicas(ctx, pool, object)
	if err != nil || len(targets) != 3 {
		t.Fatalf("expected three replicas: %+v, %v", targets, err)
	}
	size := uint32(len(payload))
	switch phase {
	case "write":
		if err := Put(ctx, routes, dataRPC, nil, pool, epoch, object, payload); err != nil {
			t.Fatal(err)
		}
	case "repair":
		if err := Publish(ctx, dataRPC, targets, epoch, object, digest, size); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("expected a missing replica before repair, got %v", err)
		}
		if err := Put(ctx, routes, dataRPC, nil, pool, epoch, object, payload); err != nil {
			t.Fatalf("same-content repair: %v", err)
		}
		for _, target := range targets {
			request := &datapb.ReadRequest{PoolId: pool, PgId: target.PGID, ObjectName: []byte(object), Length: uint64(size)}
			reply := &datapb.ReadReply{}
			if err := dataRPC.CallProto(ctx, target.Endpoints, "osd.rpc_service_osd", "process_read", request, reply); err != nil || reply.GetState() != 0 || string(reply.GetData()) != string(payload) {
				t.Fatalf("replica %d returned %+v, %v", target.OSDID, reply, err)
			}
		}
	default:
		t.Fatalf("unknown repair test phase %q", phase)
	}
}

func TestLiveReservePrepareVerify(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" {
		t.Skip("requires an isolated three-replica Immutable TCP cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL to the isolated pool ID")
	}
	tcp := datatcp.New(5*time.Second, 5*time.Second, 0)
	t.Cleanup(func() { tcp.Close() })
	dataRPC := transport.NewDataRPC(tcp, nil)
	routes, err := routing.New([]string{monitor}, dataRPC)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const epoch = 1
	object := fmt.Sprintf("prepare-verification-%d", time.Now().UnixNano())
	payload := []byte("client fanout to every replica")
	targets, err := routes.ResolveImmutableReplicas(ctx, pool, object)
	if err != nil || len(targets) != 3 {
		t.Fatalf("expected three replicas: %+v, %v", targets, err)
	}
	partialObject := object + "-partial"
	digest := sha256.Sum256(payload)
	size := uint32(len(payload))
	pgID := targets[0].PGID
	for _, phase := range []datapb.ImmutableReplicaRequest_Phase{datapb.ImmutableReplicaRequest_PREPARE, datapb.ImmutableReplicaRequest_PUBLISH} {
		legacy := &datapb.ImmutableReplicaRequest{
			PoolId: pool, PgId: pgID, ObjectName: []byte(object), Epoch: epoch,
			Primary: targets[0].OSDID, Sha256: digest[:], ExpectedSize: size, Phase: phase,
		}
		if phase == datapb.ImmutableReplicaRequest_PREPARE {
			legacy.Data = payload
		}
		for _, target := range targets {
			reply := &datapb.WriteReply{}
			if err := dataRPC.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", legacy, reply); err != nil {
				t.Fatalf("legacy %s on OSD %d: %v", phase, target.OSDID, err)
			}
			if reply.GetState() != -95 {
				t.Fatalf("legacy %s on OSD %d: state = %d, want ENOTSUP", phase, target.OSDID, reply.GetState())
			}
		}
	}
	if committed, err := routes.ReserveImmutable(ctx, pool, pgID, epoch, partialObject, digest, size); err != nil || committed {
		t.Fatalf("expected new reservation: %t, %v", committed, err)
	}
	if err := Prepare(ctx, dataRPC, targets[:2], epoch, partialObject, payload); err != nil {
		t.Fatal(err)
	}
	if err := routes.CommitImmutable(ctx, pool, pgID, epoch, partialObject, digest, size); err == nil {
		t.Fatal("monitor committed an object missing a durable replica")
	}
	if decision, err := routes.QueryImmutableDecision(ctx, pool, pgID, epoch, partialObject); err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_RESERVED {
		t.Fatalf("partial object is not reserved: %+v, %v", decision, err)
	}
	if err := ReserveAndPrepare(ctx, routes, dataRPC, pool, epoch, object, payload); err != nil {
		t.Fatal(err)
	}
	if err := Verify(ctx, dataRPC, targets, epoch, object, digest, uint32(len(payload))); err != nil {
		t.Fatal(err)
	}
	primary := targets[0]
	decision, err := routes.QueryImmutableDecision(ctx, pool, primary.PGID, epoch, object)
	if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_RESERVED {
		t.Fatalf("prepared object is not reserved: %+v, %v", decision, err)
	}
	legacy := &datapb.ImmutableReplicaRequest{
		PoolId: pool, PgId: primary.PGID, ObjectName: []byte(object), Epoch: epoch,
		Primary: primary.OSDID, Sha256: digest[:], Phase: datapb.ImmutableReplicaRequest_PUBLISH,
	}
	publishReply := &datapb.WriteReply{}
	err = dataRPC.CallProto(ctx, primary.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", legacy, publishReply)
	if err != nil || publishReply.GetState() != -95 {
		t.Fatalf("legacy publish must reject client-prepared record: %+v, %v", publishReply, err)
	}
	clientPublish := *legacy
	clientPublish.Phase = datapb.ImmutableReplicaRequest_CLIENT_PUBLISH
	clientPublish.ExpectedSize = uint32(len(payload))
	publishReply.Reset()
	err = dataRPC.CallProto(ctx, primary.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", &clientPublish, publishReply)
	if err != nil || publishReply.GetState() != -22 {
		t.Fatalf("client publish must reject a reservation without committed decision: %+v, %v", publishReply, err)
	}
	read := &datapb.ReadRequest{PoolId: pool, PgId: primary.PGID, ObjectName: []byte(object), Length: uint64(len(payload))}
	readReply := &datapb.ReadReply{}
	err = dataRPC.CallProto(ctx, primary.Endpoints, "osd.rpc_service_osd", "process_read", read, readReply)
	if err != nil || readReply.GetState() != -11 || len(readReply.GetData()) != 0 {
		t.Fatalf("uncommitted data must remain invisible: %+v, %v", readReply, err)
	}
	if err := Verify(ctx, dataRPC, targets, epoch, object, digest, uint32(len(payload))+1); err == nil {
		t.Fatal("verification accepted the wrong size")
	}
	if err := ReserveAndPrepare(ctx, routes, dataRPC, pool, epoch, object, []byte("different")); err == nil {
		t.Fatal("conflicting identity was reserved")
	}
	if len(targets) < 2 {
		t.Fatal("partial publish requires at least two replicas")
	}
	if err := routes.CommitImmutable(ctx, pool, primary.PGID, epoch, object, digest, size); err != nil {
		t.Fatalf("commit before partial publish: %v", err)
	}
	if err := Publish(ctx, dataRPC, targets[:1], epoch, object, digest, size); err != nil {
		t.Fatalf("publish to one replica: %v", err)
	}
	for index, target := range targets {
		readReply.Reset()
		err := dataRPC.CallProto(ctx, target.Endpoints, "osd.rpc_service_osd", "process_read", read, readReply)
		if index == 0 || readReply.GetState() == 0 {
			if err != nil || readReply.GetState() != 0 || string(readReply.GetData()) != string(payload) {
				t.Fatalf("published replica %d: %+v, %v", target.OSDID, readReply, err)
			}
		} else if err != nil || readReply.GetState() != -11 || len(readReply.GetData()) != 0 {
			t.Fatalf("unpublished replica %d: %+v, %v", target.OSDID, readReply, err)
		}
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := routes.CommitImmutable(ctx, pool, primary.PGID, epoch, object, digest, uint32(len(payload))); err != nil {
			t.Fatalf("commit attempt %d: %v", attempt, err)
		}
		if err := Publish(ctx, dataRPC, targets, epoch, object, digest, uint32(len(payload))); err != nil {
			t.Fatalf("publish attempt %d: %v", attempt, err)
		}
	}
	for _, target := range targets {
		readReply.Reset()
		err := dataRPC.CallProto(ctx, target.Endpoints, "osd.rpc_service_osd", "process_read", read, readReply)
		if err != nil || readReply.GetState() != 0 || string(readReply.GetData()) != string(payload) {
			t.Fatalf("replica %d returned %+v, %v", target.OSDID, readReply, err)
		}
	}
	legacyObject := object + "-legacy"
	legacyPut := &datapb.PutRequest{PoolId: pool, PgId: primary.PGID, ObjectName: []byte(legacyObject), Data: payload}
	legacyReply := &datapb.WriteReply{}
	if err := dataRPC.CallProto(ctx, primary.Endpoints, "osd.rpc_service_osd", "process_put", legacyPut, legacyReply); err != nil || legacyReply.GetState() != -95 {
		t.Fatalf("legacy put must be rejected: %+v, %v", legacyReply, err)
	}
	legacyDelete := &datapb.DeleteRequest{PoolId: pool, PgId: primary.PGID, ObjectName: []byte(object)}
	deleteReply := &datapb.DeleteReply{}
	if err := dataRPC.CallProto(ctx, primary.Endpoints, "osd.rpc_service_osd", "process_delete", legacyDelete, deleteReply); err != nil || deleteReply.GetState() != -95 {
		t.Fatalf("legacy delete must be rejected: %+v, %v", deleteReply, err)
	}
	completeObject := object + "-complete"
	for attempt := 0; attempt < 2; attempt++ {
		if err := Put(ctx, routes, dataRPC, nil, pool, epoch, completeObject, payload); err != nil {
			t.Fatalf("complete put attempt %d: %v", attempt, err)
		}
	}
	if err := Put(ctx, routes, dataRPC, nil, pool, epoch, completeObject, []byte("different")); err == nil {
		t.Fatal("complete put accepted a conflicting payload")
	}
	if err := Prepare(ctx, dataRPC, targets, epoch+1, object, payload); err == nil {
		t.Fatal("replicas accepted a mismatched placement epoch")
	}
	if err := replicate(ctx, dataRPC, targets, epoch, object, nil, [32]byte{}, 0, datapb.ImmutableReplicaRequest_REMOVE); err != nil {
		t.Fatalf("persist local tombstones before recording Monitor deletion: %v", err)
	}
	decision, err = routes.QueryImmutableDecision(ctx, pool, pgID, epoch, object)
	if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED {
		t.Fatalf("expected the decision to remain committed until delete completes: %+v, %v", decision, err)
	}
	latePrepare := clientPublish
	latePrepare.Phase = datapb.ImmutableReplicaRequest_CLIENT_PREPARE
	latePrepare.Data = payload
	for _, target := range targets {
		publishReply.Reset()
		err := dataRPC.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", &latePrepare, publishReply)
		if err != nil || publishReply.GetState() != -116 {
			t.Fatalf("late prepare on replica %d: %+v, %v; want ESTALE", target.OSDID, publishReply, err)
		}
	}
	if err := Publish(ctx, dataRPC, targets, epoch, object, digest, size); err == nil {
		t.Fatal("the still-committed Monitor decision overrode local tombstones")
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := Delete(ctx, routes, pool, epoch, object); err != nil {
			t.Fatalf("delete attempt %d: %v", attempt, err)
		}
	}
	if err := Publish(ctx, dataRPC, targets, epoch, object, digest, size); err == nil {
		t.Fatal("late publish resurrected a deleted object")
	}
	if err := Put(ctx, routes, dataRPC, nil, pool, epoch, object, payload); err == nil {
		t.Fatal("late put resurrected a deleted object")
	}
	for _, target := range targets {
		readReply.Reset()
		err := dataRPC.CallProto(ctx, target.Endpoints, "osd.rpc_service_osd", "process_read", read, readReply)
		if err != nil || readReply.GetState() != -2 || len(readReply.GetData()) != 0 {
			t.Fatalf("deleted object on replica %d: %+v, %v", target.OSDID, readReply, err)
		}
	}
}
