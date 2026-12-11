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
	if err := ReserveAndPrepare(ctx, routes, dataRPC, pool, epoch, object, payload); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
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
}
