package omnistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

func TestLiveImmutableDecisionRaftSDK(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_RAFT_FIXTURE_MONITOR")
	if monitor == "" {
		t.Skip("requires an isolated fixture with Raft-backed Immutable PG 1.2")
	}
	sdk, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	routes := sdk.(*client).routing
	ref := ChunkRef{PoolID: 1}
	seed := os.Getenv("OMNISTORE_IMMUTABLE_RAFT_FIXTURE_SEED")
	if seed == "" {
		seed = fmt.Sprint(time.Now().UnixNano())
	}
	for attempt := 0; attempt < 64; attempt++ {
		ref.ChunkID = fmt.Sprintf("sdk-raft-%s-%d", seed, attempt)
		targets, err := routes.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
		if err != nil {
			t.Fatal(err)
		}
		if targets[0].PGID == 2 {
			break
		}
	}
	leader, err := routes.Resolve(ctx, ref.PoolID, ref.ChunkID)
	if err != nil || leader.PGID != 2 || !leader.ImmutableDecisionRaft {
		t.Fatalf("expected Raft-backed PG 1.2, got %+v: %v", leader, err)
	}
	payload := []byte("immutable Raft SDK payload")
	phase := os.Getenv("OMNISTORE_IMMUTABLE_RAFT_FIXTURE_PHASE")
	if mutable := os.Getenv("OMNISTORE_MUTABLE_TEST_POOL"); phase == "" && mutable != "" {
		pool, err := strconv.ParseUint(mutable, 10, 64)
		if err != nil || pool == 0 || pool == ref.PoolID {
			t.Fatal("requires a distinct Mutable pool ID")
		}
		testLiveMutablePool(t, ctx, sdk, ChunkRef{PoolID: pool, ChunkID: ref.ChunkID})
	}
	switch phase {
	case "repair-leader-payload", "below-min-copy":
		if liveHeavyweightTransport() != "tcp" {
			t.Fatal("requires explicit TCP transport")
		}
		targets, err := routes.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
		if err != nil || len(targets) != 3 {
			t.Fatalf("expected three replicas, got %+v: %v", targets, err)
		}
		blocked := make(map[string]bool)
		for _, target := range targets {
			if (target.OSDID == leader.OSDID) != (phase == "repair-leader-payload") {
				continue
			}
			count := len(blocked)
			for _, endpoint := range target.Endpoints {
				if endpoint.Transport == transport.TCP {
					blocked[net.JoinHostPort(endpoint.Address, strconv.Itoa(int(endpoint.Port)))] = true
				}
			}
			if len(blocked) == count {
				t.Fatalf("replica %d has no distinct TCP endpoint", target.OSDID)
			}
		}
		fault := &skipRaftPrepare{Backend: datatcp.New(time.Second, time.Second, 0), blocked: blocked}
		impl := sdk.(*client)
		defer impl.transport.Close()
		impl.transport = transport.NewDataRPC(fault, nil)
		if phase == "below-min-copy" {
			if err := sdk.PutChunk(ctx, ref, payload); err == nil || !strings.Contains(err.Error(), "commit through Raft") {
				t.Fatalf("expected rejection at commit with one durable payload, got %v", err)
			}
			if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err == nil || len(body) != 0 {
				t.Fatalf("uncommitted payload became visible: %q, %v", body, err)
			}
			return
		}
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatalf("PutChunk with missing leader payload: %v", err)
		}
		if !fault.skipped.Load() {
			t.Fatal("leader prepare was not intercepted")
		}
		routes.Invalidate(ref.PoolID)
		current, err := routes.Resolve(ctx, ref.PoolID, ref.ChunkID)
		if err != nil || current.OSDID != leader.OSDID {
			t.Fatalf("expected the same leader after repair, got %+v: %v", current, err)
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(body, payload) {
			t.Fatalf("ReadChunk after leader payload repair: %q, %v", body, err)
		}
		return
	case "kill-after-commit":
		pids := strings.Fields(os.Getenv("OMNISTORE_IMMUTABLE_RAFT_FIXTURE_OSD_PIDS"))
		if len(pids) != 3 || leader.OSDID < 1 || leader.OSDID > 3 {
			t.Fatal("requires three fixture PIDs in OSD ID order")
		}
		pid, err := strconv.Atoi(pids[leader.OSDID-1])
		if err != nil || pid <= 1 {
			t.Fatalf("invalid fixture PID: %d, %v", pid, err)
		}
		var backend transport.Backend
		var tcp, rdma transport.Backend
		switch liveHeavyweightTransport() {
		case "tcp":
			backend = datatcp.New(time.Second, time.Second, 0)
		case "rdma":
			backend, err = datardma.New(time.Second)
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("fault injection requires an explicit tcp or rdma transport")
		}
		fault := &killAfterRaftCommit{Backend: backend, pid: pid}
		impl := sdk.(*client)
		defer impl.transport.Close()
		if liveHeavyweightTransport() == "rdma" {
			rdma = fault
		} else {
			tcp = fault
		}
		impl.transport = transport.NewDataRPC(tcp, rdma)
		if err := sdk.PutChunk(ctx, ref, payload); err != nil || !fault.killed {
			t.Fatalf("PutChunk across leader failure (killed=%t): %v", fault.killed, err)
		}
		current, err := routes.Resolve(ctx, ref.PoolID, ref.ChunkID)
		if err != nil || current.OSDID == leader.OSDID || !current.ImmutableDecisionRaft {
			t.Fatalf("expected a different Raft leader, got %+v: %v", current, err)
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(body, payload) {
			t.Fatalf("ReadChunk after leader failure: %q, %v", body, err)
		}
		return
	case "verify-live":
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(body, payload) {
			t.Fatalf("ReadChunk after restart: %q, %v", body, err)
		}
		return
	case "delete-existing":
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(body, payload) {
			t.Fatalf("ReadChunk before Delete: %q, %v", body, err)
		}
		if err := sdk.Delete(ctx, ref); err != nil {
			t.Fatalf("Delete existing chunk: %v", err)
		}
		fallthrough
	case "verify-deleted", "replay-deleted-repair":
		if phase == "replay-deleted-repair" {
			targets, err := routes.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
			if err != nil || len(targets) != 3 {
				t.Fatalf("expected three repair targets, got %+v: %v", targets, err)
			}
			digest := sha256.Sum256(payload)
			request := &datapb.ImmutableReplicaRequest{
				PoolId: ref.PoolID, PgId: leader.PGID, ObjectName: []byte(ref.ChunkID),
				Epoch: immutablePlacementEpoch, Primary: targets[0].OSDID,
				Sha256: digest[:], ExpectedSize: uint32(len(payload)), Data: payload,
				Phase: datapb.ImmutableReplicaRequest_DECISION_PREPARE,
			}
			for _, target := range targets {
				reply := &datapb.WriteReply{}
				if err := sdk.(*client).transport.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd",
					"process_immutable_replica", request, reply); err != nil {
					t.Fatalf("replay repair to member %d: %v", target.OSDID, err)
				}
				if reply.GetState() != -int32(syscall.ESTALE) {
					t.Fatalf("member %d did not fence deleted repair: state=%d", target.OSDID, reply.GetState())
				}
			}
		}
		if _, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) {
			t.Fatalf("ReadChunk for recovered tombstone: %v", err)
		}
		if err := sdk.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
			t.Fatalf("PutChunk for recovered tombstone: %v", err)
		}
		return
	}
	if err := sdk.PutChunk(ctx, ref, payload); err != nil {
		t.Fatalf("PutChunk: %v", err)
	}
	if err := sdk.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting PutChunk: %v", err)
	}
	if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(body, payload) {
		t.Fatalf("ReadChunk: %q, %v", body, err)
	}
	if info, err := sdk.Stat(ctx, ref); err != nil || info.Size != uint32(len(payload)) {
		t.Fatalf("Stat: %+v, %v", info, err)
	}
	checkList := os.Getenv("OMNISTORE_IMMUTABLE_RAFT_FIXTURE_ALL_PGS") == "1"
	if checkList {
		entries, more, marker, err := sdk.ListChunks(ctx, ref.PoolID, ref.ChunkID, "", 1)
		if err != nil || more || marker != "" || len(entries) != 1 ||
			entries[0].ChunkID != ref.ChunkID || entries[0].Size != uint32(len(payload)) {
			t.Fatalf("ListChunks: %+v, more=%t, marker=%q, %v", entries, more, marker, err)
		}
	}
	if phase == "leave-live" {
		return
	}
	if err := sdk.Delete(ctx, ref); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := sdk.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
		t.Fatalf("PutChunk after Delete: %v", err)
	}
	if _, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadChunk after Delete: %v", err)
	}
	if _, err := sdk.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Stat after Delete: %v", err)
	}
	if checkList {
		entries, more, marker, err := sdk.ListChunks(ctx, ref.PoolID, ref.ChunkID, "", 1)
		if err != nil || more || marker != "" || len(entries) != 0 {
			t.Fatalf("ListChunks after Delete: %+v, more=%t, marker=%q, %v", entries, more, marker, err)
		}
	}
}

type skipRaftPrepare struct {
	transport.Backend
	blocked map[string]bool
	skipped atomic.Bool
}

func (fault *skipRaftPrepare) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	if op, ok := request.(*datapb.ImmutableReplicaRequest); ok &&
		op.GetPhase() == datapb.ImmutableReplicaRequest_DECISION_PREPARE && fault.blocked[address] {
		fault.skipped.Store(true)
		response.(*datapb.WriteReply).State = -int32(syscall.EAGAIN)
		return nil
	}
	return fault.Backend.CallProto(ctx, address, service, method, request, response)
}

type killAfterRaftCommit struct {
	transport.Backend
	pid    int
	killed bool
}

func (fault *killAfterRaftCommit) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	if err := fault.Backend.CallProto(ctx, address, service, method, request, response); err != nil {
		return err
	}
	op, ok := request.(*datapb.ImmutableReplicaRequest)
	if !ok || op.GetPhase() != datapb.ImmutableReplicaRequest_DECISION_COMMIT || response.(*datapb.WriteReply).GetState() != 0 {
		return nil
	}
	process, err := os.FindProcess(fault.pid)
	if err != nil {
		return err
	}
	if err := process.Signal(syscall.SIGKILL); err != nil {
		return err
	}
	fault.killed = true
	return nil
}
