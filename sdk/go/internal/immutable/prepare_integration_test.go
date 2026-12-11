package immutable

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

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
	if err != nil || publishReply.GetState() != -22 {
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
	if err := dataRPC.CallProto(ctx, primary.Endpoints, "osd.rpc_service_osd", "process_put", legacyPut, legacyReply); err != nil || legacyReply.GetState() != 0 {
		t.Fatalf("legacy put: %+v, %v", legacyReply, err)
	}
	if err := Put(ctx, routes, dataRPC, pool, epoch, legacyObject, payload); err != nil {
		t.Fatalf("same-content retry of a published legacy object: %v", err)
	}
	completeObject := object + "-complete"
	for attempt := 0; attempt < 2; attempt++ {
		if err := Put(ctx, routes, dataRPC, pool, epoch, completeObject, payload); err != nil {
			t.Fatalf("complete put attempt %d: %v", attempt, err)
		}
	}
	if err := Put(ctx, routes, dataRPC, pool, epoch, completeObject, []byte("different")); err == nil {
		t.Fatal("complete put accepted a conflicting payload")
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := Delete(ctx, routes, dataRPC, pool, epoch, object); err != nil {
			t.Fatalf("delete attempt %d: %v", attempt, err)
		}
	}
	if err := Publish(ctx, dataRPC, targets, epoch, object, digest, size); err == nil {
		t.Fatal("late publish resurrected a deleted object")
	}
	if err := Put(ctx, routes, dataRPC, pool, epoch, object, payload); err == nil {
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
