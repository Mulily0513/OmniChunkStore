package omnistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
	"omnistorage/sdk/go/replicaverify"
)

func TestLiveImmutableWriterCrashMatrix(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR") == "" {
		t.Skip("requires an isolated three-replica Immutable cluster")
	}
	if os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL") == "" {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL to the isolated pool ID")
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []struct {
		name, crash, resume, count, marker string
	}{
		{"reserved", "prepare-kill", "resume-prepare", "0", "Reservation acknowledged before prepare; killing client"},
		{"prepared-one", "prepare-kill", "resume-prepare", "1", "Prepare acknowledged before commit; killing client"},
		{"prepared-two", "prepare-kill", "resume-prepare", "2", "Prepare acknowledged before commit; killing client"},
		{"prepared-all", "prepare-kill", "resume-prepare", "", "Prepare acknowledged before commit; killing client"},
		{"committed", "commit-kill", "resume-commit", "", "Commit acknowledged before publish; killing client"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			object := fmt.Sprintf("writer-crash-%s-%d", scenario.name, time.Now().UnixNano())
			run := func(phase string) ([]byte, error) {
				child := exec.CommandContext(ctx, executable, "-test.v", "-test.run=^TestLiveImmutablePrimaryReadRepair$")
				child.Env = append(os.Environ(),
					"OMNISTORE_IMMUTABLE_READ_REPAIR_PHASE="+phase,
					"OMNISTORE_IMMUTABLE_TEST_OBJECT="+object,
					"OMNISTORE_IMMUTABLE_TEST_PREPARE_COUNT="+scenario.count)
				return child.CombinedOutput()
			}
			output, err := run(scenario.crash)
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				t.Fatalf("expected the writer to be killed: %v\n%s", err, output)
			}
			status, ok := exit.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL || ctx.Err() != nil ||
				!bytes.Contains(output, []byte(scenario.marker)) {
				t.Fatalf("writer did not reach the crash point: %v\n%s", err, output)
			}
			output, err = run(scenario.resume)
			if err != nil || !bytes.Contains(output, []byte("--- PASS: TestLiveImmutablePrimaryReadRepair")) {
				t.Fatalf("fresh client failed to recover: %v\n%s", err, output)
			}
		})
	}
}

func TestLiveImmutablePrimaryReadRepair(t *testing.T) {
	phase := os.Getenv("OMNISTORE_IMMUTABLE_READ_REPAIR_PHASE")
	if phase == "" {
		t.Skip("requires an isolated cluster and a restored pre-write primary disk")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Immutable pool ID")
	}
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	sdk, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: "primary-read-repair-live"}
	if object := os.Getenv("OMNISTORE_IMMUTABLE_TEST_OBJECT"); object != "" {
		ref.ChunkID = object
	}
	payload := []byte("restore primary from a verified secondary")
	if os.Getenv("OMNISTORE_IMMUTABLE_TEST_MAX_PAYLOAD") == "1" {
		seed := payload
		payload = make([]byte, 4<<20)
		for offset := 0; offset < len(payload); offset += len(seed) {
			copy(payload[offset:], seed)
		}
	}
	impl := sdk.(*client)
	targets, err := impl.routing.ResolveImmutableReplicas(ctx, pool, ref.ChunkID)
	if err != nil || len(targets) != 3 {
		t.Fatalf("expected three replicas: %+v, %v", targets, err)
	}
	t.Logf("primary OSD: %d", targets[0].OSDID)
	switch phase {
	case "full-copy-offline":
		if err := sdk.PutChunk(ctx, ref, payload); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("default policy must reject a write with an offline member: %v", err)
		}
		decision, err := impl.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
		if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_RESERVED {
			t.Fatalf("expected reserved identity with a missing replica: %v, %v", decision, err)
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) || len(body) != 0 {
			t.Fatalf("uncommitted write became readable: %q, %v", body, err)
		}
		if _, err := sdk.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
			t.Fatalf("uncommitted write was visible to Stat with primary offline: %v", err)
		}
	case "legacy-seed":
		request := &datapb.PutRequest{PoolId: pool, PgId: targets[0].PGID, ObjectName: []byte(ref.ChunkID), Data: payload}
		reply := &datapb.WriteReply{}
		if err := impl.transport.CallProto(ctx, targets[0].Endpoints, dataRPCService, "process_put", request, reply); err != nil || reply.GetState() != 0 {
			t.Fatalf("old OSD did not publish legacy object: %v, %v", reply, err)
		}
	case "legacy-upgrade":
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
			t.Fatalf("read legacy record without rewriting it: %q, %v", body, err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, uint32(len(payload)), true)
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatalf("same-content adoption of published legacy record: %v", err)
		}
		if err := sdk.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, ErrConflict) {
			t.Fatalf("different content replaced adopted record: %v", err)
		}
		if err := sdk.Delete(ctx, ref); err != nil {
			t.Fatalf("delete adopted legacy record: %v", err)
		}
		if _, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) {
			t.Fatalf("adopted record visible after delete: %v", err)
		}
	case "lost-commit-reply":
		proxy := startLostCommitProxy(t, monitor, ref.ChunkID)
		writer, err := New(Config{Monitors: []string{proxy.address}, DataTransport: "tcp", MaxRetries: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		if err := writer.PutChunk(ctx, ref, payload); err == nil || proxy.lost.Load() == 0 {
			t.Fatalf("expected a lost reply after commit, got %v (%d replies discarded)", err, proxy.lost.Load())
		}
		decision, err := impl.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
		if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED {
			t.Fatalf("lost reply did not leave a committed identity: %v, %v", decision, err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, uint32(len(payload)), true)
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatalf("retry after losing the commit reply: %v", err)
		}
		if err := sdk.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, ErrConflict) {
			t.Fatalf("retry replaced the committed identity: %v", err)
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(body, payload) {
			t.Fatalf("read after the same-identity retry: %q, %v", body, err)
		}
	case "ready":
		verifier := replicaverify.New(time.Second)
		defer verifier.Close()
		for _, target := range targets {
			err := verifier.Verify(ctx, target.Endpoints, pool, target.PGID, immutablePlacementEpoch, targets[0].OSDID,
				ref.ChunkID, sha256.Sum256(payload), uint32(len(payload)))
			if !errors.Is(err, syscall.ENOENT) {
				t.Fatalf("replica %d did not confirm the object is absent: %v", target.OSDID, err)
			}
		}
	case "lost-prepare-reply":
		fault := &lostPrepareReply{Backend: datatcp.New(time.Second, time.Second, 0), object: ref.ChunkID}
		if err := impl.transport.Close(); err != nil {
			t.Fatal(err)
		}
		impl.transport = transport.NewDataRPC(fault, nil)
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatalf("commit after losing all durable prepare replies: %v", err)
		}
		if lost := fault.lost.Load(); lost != int32(len(targets)) {
			t.Fatalf("discarded %d successful prepare replies, want %d", lost, len(targets))
		}
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatalf("same-identity retry: %v", err)
		}
		if err := sdk.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, ErrConflict) {
			t.Fatalf("different payload replaced committed identity: %v", err)
		}
	case "prepare-kill", "commit-kill", "partial-publish-kill":
		prepareCount := os.Getenv("OMNISTORE_IMMUTABLE_TEST_PREPARE_COUNT")
		if phase == "prepare-kill" && prepareCount != "" {
			count, err := strconv.Atoi(prepareCount)
			if err != nil || count < 0 || count >= len(targets) {
				t.Fatalf("expected a partial Prepare count, got %q", prepareCount)
			}
			digest := sha256.Sum256(payload)
			size := uint32(len(payload))
			committed, err := impl.routing.ReserveImmutable(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID, digest, size)
			if err != nil || committed {
				t.Fatalf("expected a fresh reservation: committed=%t, %v", committed, err)
			}
			if count > 0 {
				if err := immutable.Prepare(ctx, impl.transport, targets[:count], immutablePlacementEpoch, ref.ChunkID, payload); err != nil {
					t.Fatal(err)
				}
				if err := immutable.Verify(ctx, impl.transport, targets[:count], immutablePlacementEpoch, ref.ChunkID, digest, size); err != nil {
					t.Fatalf("selected replicas did not persist Prepare: %v", err)
				}
			}
		} else if err := immutable.ReserveAndPrepare(ctx, impl.routing, impl.transport, pool, immutablePlacementEpoch, ref.ChunkID, payload); err != nil {
			t.Fatal(err)
		}
		if phase != "prepare-kill" {
			if err := impl.routing.CommitImmutable(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID, sha256.Sum256(payload), uint32(len(payload))); err != nil {
				t.Fatal(err)
			}
		}
		if phase == "partial-publish-kill" {
			if err := immutable.PublishReplica(ctx, impl.transport, targets[0].OSDID, targets[1], immutablePlacementEpoch,
				ref.ChunkID, sha256.Sum256(payload), uint32(len(payload))); err != nil {
				t.Fatal(err)
			}
		}
		process, err := os.FindProcess(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		if phase == "partial-publish-kill" {
			fmt.Println("One replica acknowledged publish; killing client")
		} else if phase == "commit-kill" {
			fmt.Println("Commit acknowledged before publish; killing client")
		} else if prepareCount == "0" {
			fmt.Println("Reservation acknowledged before prepare; killing client")
		} else {
			fmt.Println("Prepare acknowledged before commit; killing client")
		}
		if err := process.Kill(); err != nil {
			t.Fatal(err)
		}
	case "resume-prepare":
		decision, err := impl.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
		if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_RESERVED {
			t.Fatalf("expected reserved identity after client exit: %v, %v", decision, err)
		}
		if _, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) {
			t.Fatalf("prepared object visible after client exit: %v", err)
		}
		if _, err := sdk.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
			t.Fatalf("prepared object visible to Stat after client exit: %v", err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, 0, false)
		if err := sdk.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, ErrConflict) {
			t.Fatalf("different payload replaced reserved identity: %v", err)
		}
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatal(err)
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
			t.Fatalf("resumed payload: %q, %v", body, err)
		}
		if err := immutable.Verify(ctx, impl.transport, targets, immutablePlacementEpoch, ref.ChunkID, sha256.Sum256(payload), uint32(len(payload))); err != nil {
			t.Fatalf("resumed write did not persist the original data on every replica: %v", err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, uint32(len(payload)), true)
	case "resume-commit":
		decision, err := impl.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
		if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED {
			t.Fatalf("expected committed identity after client exit: %v, %v", decision, err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, uint32(len(payload)), true)
		if info, err := sdk.Stat(ctx, ref); err != nil || info.Size != uint32(len(payload)) {
			t.Fatalf("stat committed object before publication: %+v, %v", info, err)
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
			t.Fatalf("read recovery without the original client: %q, %v", body, err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, uint32(len(payload)), true)
	case "write", "write-kill":
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatal(err)
		}
		if phase == "write-kill" {
			process, err := os.FindProcess(os.Getpid())
			if err != nil {
				t.Fatal(err)
			}
			fmt.Println("PutChunk acknowledged; killing client")
			if err := process.Kill(); err != nil {
				t.Fatal(err)
			}
		}
	case "prepare-only":
		if err := immutable.ReserveAndPrepare(ctx, impl.routing, impl.transport, pool, immutablePlacementEpoch, ref.ChunkID, payload); err != nil {
			t.Fatal(err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, 0, false)
	case "offline-access":
		probe := replicaverify.New(time.Second)
		defer probe.Close()
		primary := targets[0]
		if err := probe.Verify(ctx, primary.Endpoints, pool, primary.PGID, immutablePlacementEpoch, primary.OSDID,
			ref.ChunkID, sha256.Sum256(payload), uint32(len(payload))); err == nil {
			t.Fatal("expected the primary to be unavailable")
		}
		info, err := sdk.Stat(ctx, ref)
		if err != nil || uint64(info.Size) != uint64(len(payload)) {
			t.Fatalf("stat while primary is offline: %+v, %v", info, err)
		}
		body, err := sdk.ReadChunk(ctx, ref, 1, 5)
		if err != nil || string(body) != string(payload[1:6]) {
			t.Fatalf("range read while primary is offline: %q, %v", body, err)
		}
	case "read":
		digest := sha256.Sum256(payload)
		size := uint32(len(payload))
		if err := immutable.Publish(ctx, impl.transport, targets[:1], immutablePlacementEpoch, ref.ChunkID, digest, size); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("expected primary to be missing before repair: %v", err)
		}
		if body, err := sdk.ReadChunkInto(ctx, ref, 1, 5, nil); err != nil || string(body) != string(payload[1:6]) {
			t.Fatalf("backup range read: %q, %v", body, err)
		}
		if err := immutable.Verify(ctx, impl.transport, targets[:1], immutablePlacementEpoch, ref.ChunkID, digest, size); err != nil {
			t.Fatalf("verify repaired primary: %v", err)
		}
	case "verify", "verify-primary":
		verifiedTargets := targets
		if phase == "verify-primary" {
			verifiedTargets = targets[:1]
		}
		if err := immutable.Verify(ctx, impl.transport, verifiedTargets, immutablePlacementEpoch, ref.ChunkID, sha256.Sum256(payload), uint32(len(payload))); err != nil {
			t.Fatalf("verify repaired replicas: %v", err)
		}
		for _, target := range verifiedTargets {
			request := &datapb.ReadRequest{PoolId: pool, PgId: target.PGID, ObjectName: []byte(ref.ChunkID), Length: uint64(len(payload))}
			reply := &datapb.ReadReply{}
			if err := impl.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_read", request, reply); err != nil {
				t.Fatalf("read replica %d: %v", target.OSDID, err)
			}
			if reply.GetState() != 0 || !bytes.Equal(reply.GetData(), payload) {
				t.Fatalf("replica %d returned state %d and %d bytes; want %d matching bytes", target.OSDID, reply.GetState(), len(reply.GetData()), len(payload))
			}
		}
		checkLiveListVisibility(t, ctx, sdk, ref, uint32(len(payload)), true)
	case "osd-copy":
		primary, source := targets[0], targets[1]
		digest := sha256.Sum256(payload)
		size := uint32(len(payload))
		verifier := replicaverify.New(3 * time.Second)
		defer verifier.Close()
		if err := verifier.PublishRepair(ctx, primary.Endpoints, pool, primary.PGID, immutablePlacementEpoch, primary.OSDID, ref.ChunkID, digest, size); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("expected primary to be missing before OSD copy: %v", err)
		}
		if err := verifier.CopyRepair(ctx, source.Endpoints, pool, source.PGID, immutablePlacementEpoch, primary.OSDID, ref.ChunkID, digest, size, primary.OSDID); err != nil {
			t.Fatalf("OSD %d to OSD %d copy: %v", source.OSDID, primary.OSDID, err)
		}
		if err := verifier.PublishRepair(ctx, primary.Endpoints, pool, primary.PGID, immutablePlacementEpoch, primary.OSDID, ref.ChunkID, digest, size); err != nil {
			t.Fatalf("publish OSD repair: %v", err)
		}
		if err := immutable.Verify(ctx, impl.transport, targets, immutablePlacementEpoch, ref.ChunkID, digest, size); err != nil {
			t.Fatalf("verify replicas after OSD copy: %v", err)
		}
		info, err := sdk.Stat(ctx, ref)
		if err != nil || uint64(info.Size) != uint64(size) {
			t.Fatalf("stat repaired primary: %+v, %v", info, err)
		}
	case "delete-before-publish":
		primary, source := targets[0], targets[1]
		digest := sha256.Sum256(payload)
		size := uint32(len(payload))
		verifier := replicaverify.New(3 * time.Second)
		defer verifier.Close()
		publish := func() error {
			return verifier.PublishRepair(ctx, primary.Endpoints, pool, primary.PGID, immutablePlacementEpoch, primary.OSDID, ref.ChunkID, digest, size)
		}
		if err := publish(); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("expected primary to be missing before repair: %v", err)
		}
		if err := verifier.CopyRepair(ctx, source.Endpoints, pool, source.PGID, immutablePlacementEpoch, primary.OSDID, ref.ChunkID, digest, size, primary.OSDID); err != nil {
			t.Fatalf("copy repair before delete: %v", err)
		}
		if err := sdk.Delete(ctx, ref); err != nil {
			t.Fatalf("delete between repair copy and publish: %v", err)
		}
		if err := publish(); err == nil {
			t.Fatal("late repair publish succeeded after deletion")
		}
		for _, target := range targets {
			request := &datapb.ImmutableReplicaRequest{
				PoolId: pool, PgId: target.PGID, Epoch: immutablePlacementEpoch, Primary: primary.OSDID,
				ObjectName: []byte(ref.ChunkID), Sha256: digest[:], ExpectedSize: size,
				Phase: datapb.ImmutableReplicaRequest_CLIENT_PREPARE, Data: payload,
			}
			reply := &datapb.WriteReply{}
			if err := impl.transport.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, reply); err != nil {
				t.Fatalf("late prepare to OSD %d: %v", target.OSDID, err)
			}
			if reply.GetState() != -int32(syscall.ESTALE) {
				t.Fatalf("OSD %d did not fence late prepare: state %d", target.OSDID, reply.GetState())
			}
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, size); !errors.Is(err, ErrNotFound) || len(body) != 0 {
			t.Fatalf("read after late publish: %q, %v", body, err)
		}
		if _, err := sdk.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
			t.Fatalf("stat after late repair: %v", err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, 0, false)
	case "pending-delete-visible", "pending-delete-fallback", "pending-delete-uncommitted":
		decision, err := impl.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
		if !errors.Is(mapWireError(err), ErrUnavailable) || decision != nil {
			t.Fatalf("expected a persisted pending delete: %+v, %v", decision, err)
		}
		body, readErr := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload)))
		info, statErr := sdk.Stat(ctx, ref)
		if phase == "pending-delete-visible" {
			if readErr != nil || !bytes.Equal(body, payload) {
				t.Fatalf("read from preferred replica before tombstone: %q, %v", body, readErr)
			}
			if statErr != nil || info.Size != uint32(len(payload)) {
				t.Fatalf("stat from preferred replica before tombstone: %+v, %v", info, statErr)
			}
		} else {
			if !errors.Is(readErr, ErrUnavailable) || len(body) != 0 {
				t.Fatalf("fallback read during pending delete: %q, %v", body, readErr)
			}
			if !errors.Is(statErr, ErrUnavailable) {
				t.Fatalf("fallback stat during pending delete: %+v, %v", info, statErr)
			}
		}
		if phase == "pending-delete-uncommitted" {
			checkLiveListVisibility(t, ctx, sdk, ref, 0, false)
		} else {
			checkLiveListVisibility(t, ctx, sdk, ref, uint32(len(payload)), true)
		}
		if err := sdk.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
			t.Fatalf("Put was not fenced by the pending delete: %v", err)
		}
	case "delete", "verify-deleted":
		if phase == "delete" {
			if err := sdk.Delete(ctx, ref); err != nil {
				t.Fatalf("delete repaired object: %v", err)
			}
		}
		decision, err := impl.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
		if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_DELETED {
			t.Fatalf("expected a durable delete decision: %+v, %v", decision, err)
		}
		if err := immutable.RepairPrimary(ctx, impl.transport, targets[0], immutablePlacementEpoch, ref.ChunkID, payload); err == nil {
			t.Fatal("late repair succeeded after durable deletion")
		}
		if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) || len(body) != 0 {
			t.Fatalf("read after late repair: %q, %v", body, err)
		}
		if _, err := sdk.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
			t.Fatalf("stat after durable deletion: %v", err)
		}
		checkLiveListVisibility(t, ctx, sdk, ref, 0, false)
	default:
		t.Fatalf("unknown read repair phase: %q", phase)
	}
}

func TestLiveHeavyweightPublicAPI(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" {
		t.Skip("requires an isolated three-replica Immutable cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL to the isolated pool ID")
	}
	client, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: fmt.Sprintf("public-heavyweight-%d", time.Now().UnixNano())}
	if mutable := os.Getenv("OMNISTORE_MUTABLE_TEST_POOL"); mutable != "" {
		mutablePool, err := strconv.ParseUint(mutable, 10, 64)
		if err != nil || mutablePool == 0 || mutablePool == pool {
			t.Fatal("set OMNISTORE_MUTABLE_TEST_POOL to a distinct Mutable pool ID")
		}
		testLiveMutablePool(t, ctx, client, ChunkRef{PoolID: mutablePool, ChunkID: ref.ChunkID})
	}
	if object := os.Getenv("OMNISTORE_IMMUTABLE_TEST_OBJECT"); object != "" {
		ref.ChunkID = object
	}
	payload := []byte("public heavyweight client")
	for attempt := 0; attempt < 2; attempt++ {
		if err := client.PutChunk(ctx, ref, payload); err != nil {
			t.Fatalf("put attempt %d: %v", attempt, err)
		}
	}
	if err := client.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting put: %v", err)
	}
	if info, err := client.Stat(ctx, ref); err != nil || uint64(info.Size) != uint64(len(payload)) {
		t.Fatalf("stat: %+v, %v", info, err)
	}
	checkLiveListVisibility(t, ctx, client, ref, uint32(len(payload)), true)
	if body, err := client.ReadChunkInto(ctx, ref, 1, 5, nil); err != nil || string(body) != string(payload[1:6]) {
		t.Fatalf("range read: %q, %v", body, err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after delete: %v", err)
	}
	checkLiveListVisibility(t, ctx, client, ref, 0, false)
	if err := client.PutChunk(ctx, ref, payload); !errors.Is(err, ErrDeleted) {
		t.Fatalf("put after deletion: %v", err)
	}
	testLiveRecoverPublication(t, ctx, client, monitor, ref, payload)
	if os.Getenv("OMNISTORE_IMMUTABLE_TEST_CROSS_PG") == "1" {
		testLiveImmutablePagination(t, ctx, client, ref, payload)
	}
	if liveHeavyweightTransport() == "tcp" {
		testLiveCorruptBackup(t, ctx, client, monitor, ref, payload)
	}
	testLiveConflictingPuts(t, ctx, client, monitor, ref)
	for _, size := range []int{0, 4 << 20} {
		t.Run(fmt.Sprintf("immutable-size-%d", size), func(t *testing.T) {
			boundary := ref
			boundary.ChunkID += fmt.Sprintf("-size-%d", size)
			payload := make([]byte, size)
			for index := range payload {
				payload[index] = byte(index % 251)
			}
			if err := client.PutChunk(ctx, boundary, payload); err != nil {
				t.Fatalf("put: %v", err)
			}
			if info, err := client.Stat(ctx, boundary); err != nil || uint64(info.Size) != uint64(size) {
				t.Fatalf("stat: %+v, %v", info, err)
			}
			if body, err := client.ReadChunkInto(ctx, boundary, 0, uint32(size), nil); err != nil || !bytes.Equal(body, payload) {
				t.Fatalf("read: got %d bytes, want %d, error %v", len(body), size, err)
			}
			if err := client.Delete(ctx, boundary); err != nil {
				t.Fatalf("delete: %v", err)
			}
			if _, err := client.Stat(ctx, boundary); !errors.Is(err, ErrNotFound) {
				t.Fatalf("stat after delete: %v", err)
			}
		})
	}
	testLiveStaleEpoch(t, ctx, client, ref, payload)
	if os.Getenv("OMNISTORE_IMMUTABLE_TEST_KILL_PRIMARY") == "1" {
		testLiveBackupRead(t, ctx, client, ref, payload)
	}
}

func testLiveImmutablePagination(t *testing.T, ctx context.Context, public Client, ref ChunkRef, payload []byte) {
	sdk := public.(*client)
	t.Helper()
	prefix := fmt.Sprintf("pagination-%d-", time.Now().UnixNano())
	var expected []string
	pgs := make(map[uint64]bool)
	for index := 0; index < 64 && (len(expected) < 3 || len(pgs) < 2); index++ {
		ref.ChunkID = fmt.Sprintf("%s%02d", prefix, index)
		if index == 1 {
			if err := immutable.ReserveAndPrepare(ctx, sdk.routing, sdk.transport, ref.PoolID, immutablePlacementEpoch, ref.ChunkID, payload); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := sdk.PutChunk(ctx, ref, payload); err != nil {
			t.Fatal(err)
		}
		if index == 2 {
			if err := sdk.Delete(ctx, ref); err != nil {
				t.Fatal(err)
			}
			continue
		}
		targets, err := sdk.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
		if err != nil || len(targets) == 0 {
			t.Fatalf("resolve %q: %v", ref.ChunkID, err)
		}
		pgs[uint64(targets[0].PGID)] = true
		expected = append(expected, ref.ChunkID)
	}
	if len(pgs) < 2 {
		t.Fatal("pagination fixture requires objects on at least two PGs")
	}
	marker := ""
	for offset := 0; offset < len(expected); offset += 2 {
		end := offset + 2
		if end > len(expected) {
			end = len(expected)
		}
		entries, more, next, err := sdk.ListChunks(ctx, ref.PoolID, prefix, marker, 2)
		if err != nil || len(entries) != end-offset || more != (end < len(expected)) {
			t.Fatalf("list after %q: entries=%+v more=%t error=%v", marker, entries, more, err)
		}
		for index, entry := range entries {
			if entry.ChunkID != expected[offset+index] || entry.Size != uint32(len(payload)) {
				t.Fatalf("list entry %+v, want %q (%d bytes)", entry, expected[offset+index], len(payload))
			}
		}
		if more && next != expected[end-1] {
			t.Fatalf("next marker %q, want %q", next, expected[end-1])
		}
		marker = next
	}
}

func checkLiveListVisibility(t *testing.T, ctx context.Context, client Client, ref ChunkRef, size uint32, visible bool) {
	t.Helper()
	entries, more, _, err := client.ListChunks(ctx, ref.PoolID, ref.ChunkID, "", 100)
	if err != nil || more {
		t.Fatalf("list %q: more=%t, err=%v", ref.ChunkID, more, err)
	}
	for _, entry := range entries {
		if entry.ChunkID != ref.ChunkID {
			continue
		}
		if !visible || entry.Size != size {
			t.Fatalf("unexpected listed entry for %q: %+v", ref.ChunkID, entry)
		}
		return
	}
	if visible {
		t.Fatalf("list did not include %q", ref.ChunkID)
	}
}

func TestLiveMutableCachedLeaderFailover(t *testing.T) {
	if os.Getenv("OMNISTORE_MUTABLE_TEST_KILL_LEADER") != "1" {
		t.Skip("requires an isolated three-replica Mutable cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_MUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Mutable pool ID")
	}
	sdk, err := New(Config{Monitors: []string{os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: "mutable-cached-leader-failover"}
	payload := []byte("acknowledged before leader exit")
	if count, err := sdk.WriteAt(ctx, ref, 0, payload); err != nil || count != len(payload) {
		t.Fatalf("initial write: %d, %v", count, err)
	}
	routes := sdk.(*client).routing
	leader, err := routes.ResolveWithExcludedOSDs(ctx, pool, ref.ChunkID, nil)
	if err != nil || leader.Immutable || leader.OSDID <= 0 {
		t.Fatalf("resolve cached leader: %+v, %v", leader, err)
	}
	key := fmt.Sprintf("OMNISTORE_IMMUTABLE_TEST_OSD_%d_PID", leader.OSDID)
	pid, err := strconv.Atoi(os.Getenv(key))
	if err != nil || pid <= 1 {
		t.Fatalf("set %s to the isolated leader process ID", key)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Kill(); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; ; attempt++ {
		body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload)))
		if err == nil {
			if string(body) != string(payload) {
				t.Fatalf("read after leader exit: %q", body)
			}
			t.Logf("read recovered after %d SDK call(s), killed OSD %d", attempt, leader.OSDID)
			newPayload := []byte("acknowledged by the replacement leader")
			if count, err := sdk.WriteAt(ctx, ref, uint32(len(payload)), newPayload); err != nil || count != len(newPayload) {
				t.Fatalf("write after leader exit: %d, %v", count, err)
			}
			want := append(payload, newPayload...)
			if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(want))); err != nil || !bytes.Equal(body, want) {
				t.Fatalf("read back write after leader exit: %q, %v", body, err)
			}
			return
		}
		if ctx.Err() != nil || (!errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrNotLeader)) {
			t.Fatalf("read after leader exit: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func testLiveMutablePool(t *testing.T, ctx context.Context, client Client, ref ChunkRef) {
	t.Helper()
	payload := []byte("mutable raft write")
	if count, err := client.WriteAt(ctx, ref, 0, payload); err != nil || count != len(payload) {
		t.Fatalf("mutable write: %d, %v", count, err)
	}
	if info, err := client.Stat(ctx, ref); err != nil || uint64(info.Size) != uint64(len(payload)) {
		t.Fatalf("mutable stat: %+v, %v", info, err)
	}
	if body, err := client.ReadChunkInto(ctx, ref, 0, uint32(len(payload)), nil); err != nil || string(body) != string(payload) {
		t.Fatalf("mutable read: %q, %v", body, err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatalf("mutable delete: %v", err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mutable stat after delete: %v", err)
	}
}

func testLiveConflictingPuts(t *testing.T, ctx context.Context, first Client, monitor string, ref ChunkRef) {
	t.Helper()
	second, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	ref.ChunkID += "-concurrent"
	type result struct {
		payload string
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for index, writer := range []Client{first, second} {
		payload := fmt.Sprintf("writer-%d", index)
		go func(writer Client, payload string) {
			<-start
			results <- result{payload: payload, err: writer.PutChunk(ctx, ref, []byte(payload))}
		}(writer, payload)
	}
	close(start)
	var winner string
	conflicts := 0
	for attempt := 0; attempt < 2; attempt++ {
		outcome := <-results
		switch {
		case outcome.err == nil:
			winner = outcome.payload
		case errors.Is(outcome.err, ErrConflict):
			conflicts++
		default:
			t.Errorf("unexpected put error for %q: %v", outcome.payload, outcome.err)
		}
	}
	if winner == "" || conflicts != 1 {
		t.Fatalf("expected one successful writer and one conflict, got winner=%q conflicts=%d", winner, conflicts)
	}
	for _, reader := range []Client{first, second} {
		body, err := reader.ReadChunk(ctx, ref, 0, uint32(len(winner)))
		if err != nil || string(body) != winner {
			t.Fatalf("expected committed winner %q, got %q, %v", winner, body, err)
		}
	}
}

func testLiveStaleEpoch(t *testing.T, ctx context.Context, public Client, ref ChunkRef, payload []byte) {
	t.Helper()
	sdk := public.(*client)
	ref.ChunkID += "-stale-epoch"
	if err := public.PutChunk(ctx, ref, payload); err != nil {
		t.Fatal(err)
	}
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if err != nil {
		t.Fatal(err)
	}
	staleEpoch := uint64(immutablePlacementEpoch - 1)
	if err := sdk.routing.DeleteImmutableDecision(ctx, ref.PoolID, targets[0].PGID, staleEpoch, ref.ChunkID); err == nil {
		t.Fatal("Monitor accepted a stale-epoch delete")
	}
	for _, target := range targets {
		request := &datapb.ImmutableReplicaRequest{PoolId: ref.PoolID, PgId: target.PGID,
			ObjectName: []byte(ref.ChunkID), Epoch: staleEpoch, Primary: targets[0].OSDID, Phase: datapb.ImmutableReplicaRequest_REMOVE}
		reply := &datapb.WriteReply{}
		if err := sdk.transport.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, reply); err != nil || reply.GetState() != -int32(syscall.EAGAIN) {
			t.Fatalf("OSD %d stale-epoch removal: state=%d, %v", target.OSDID, reply.GetState(), err)
		}
	}
	if body, err := public.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
		t.Fatalf("stale-epoch request changed object: data=%q, %v", body, err)
	}
}

func testLiveRecoverPublication(t *testing.T, ctx context.Context, public Client, monitor string, ref ChunkRef, payload []byte) {
	t.Helper()
	sdk := public.(*client)
	ref.ChunkID += "-recover"
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if err != nil {
		t.Fatal(err)
	}
	if err := immutable.ReserveAndPrepare(ctx, sdk.routing, sdk.transport, ref.PoolID, immutablePlacementEpoch, ref.ChunkID, payload); err != nil {
		t.Fatal(err)
	}
	checkLiveListVisibility(t, ctx, public, ref, 0, false)
	if _, err := public.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("uncommitted prepared object is visible to Stat: %v", err)
	}
	if _, err := public.ReadChunk(ctx, ref, 0, uint32(len(payload))); !errors.Is(err, ErrNotFound) {
		t.Fatalf("uncommitted prepared object is readable: %v", err)
	}
	if err := sdk.routing.CommitImmutable(ctx, ref.PoolID, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID, sha256.Sum256(payload), uint32(len(payload))); err != nil {
		t.Fatal(err)
	}
	recovery, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport()})
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	if body, err := recovery.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
		t.Fatalf("read recovery of committed, unpublished object: %q, %v", body, err)
	}
	checkLiveListVisibility(t, ctx, recovery, ref, uint32(len(payload)), true)
}

type corruptBackupBackend struct {
	transport.Backend
	primary     string
	corrupt     string
	corruptAll  bool
	modified    int
	statUnknown bool
	missing     bool
	inject      bool
	leaderCalls int
	cancelRead  context.CancelFunc
}

func (fault *corruptBackupBackend) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	if method == "get_leader" {
		fault.leaderCalls++
		return fmt.Errorf("immutable reader requested a leader")
	}
	if !fault.inject {
		return fault.Backend.CallProto(ctx, address, service, method, request, response)
	}
	if fault.missing {
		switch reply := response.(type) {
		case *datapb.ReadReply:
			reply.State = -int32(syscall.ENOENT)
			if fault.cancelRead != nil {
				fault.cancelRead()
			}
			return nil
		case *datapb.WriteReply:
			reply.State = -int32(syscall.ENOENT)
			return nil
		}
	}
	if method == "process_stat" && !fault.statUnknown {
		fault.statUnknown = true
		return transport.ErrUnknownOutcome
	}
	if method == "process_read" && address == fault.primary {
		return transport.ErrConnect
	}
	if err := fault.Backend.CallProto(ctx, address, service, method, request, response); err != nil {
		return err
	}
	reply, _ := response.(*datapb.ReadReply)
	if into, ok := response.(*readReplyInto); ok {
		reply = &into.ReadReply
	}
	if reply != nil && (fault.corruptAll || address == fault.corrupt) && len(reply.Data) > 0 {
		reply.Data[0] ^= 0xff
		fault.modified++
	}
	return nil
}

func testLiveCorruptBackup(t *testing.T, ctx context.Context, writer Client, monitor string, ref ChunkRef, payload []byte) {
	t.Helper()
	ref.ChunkID += "-corrupt-backup"
	if err := writer.PutChunk(ctx, ref, payload); err != nil {
		t.Fatal(err)
	}
	reader, err := New(Config{Monitors: []string{monitor}, DataTransport: "tcp", MaxRetries: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	sdk := reader.(*client)
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if err != nil || len(targets) != 3 {
		t.Fatalf("expected three replicas: %+v, %v", targets, err)
	}
	address := func(endpoints []transport.Endpoint) string {
		for _, endpoint := range endpoints {
			if endpoint.Transport == transport.TCP {
				return net.JoinHostPort(endpoint.Address, strconv.Itoa(int(endpoint.Port)))
			}
		}
		t.Fatal("replica has no TCP endpoint")
		return ""
	}
	fault := &corruptBackupBackend{Backend: datatcp.New(time.Second, time.Second, 0),
		primary: address(targets[0].Endpoints), corrupt: address(targets[1].Endpoints)}
	if err := sdk.transport.Close(); err != nil {
		t.Fatal(err)
	}
	sdk.transport = transport.NewDataRPC(fault, nil)
	sdk.routing, err = routing.New([]string{monitor}, sdk.transport)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := reader.Stat(ctx, ref); err != nil || info.Size != uint32(len(payload)) {
		t.Fatalf("stat without leader lookup: %+v, %v", info, err)
	}
	if body, err := reader.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || !bytes.Equal(body, payload) {
		t.Fatalf("read without leader lookup: %q, %v", body, err)
	}
	fault.inject = true
	if info, err := reader.Stat(ctx, ref); err != nil || info.Size != uint32(len(payload)) || !fault.statUnknown {
		t.Fatalf("stat after injected unknown outcome: %+v, injected=%t, %v", info, fault.statUnknown, err)
	}
	buffer := bytes.Repeat([]byte{0xa5}, len(payload))
	body, err := reader.ReadChunkInto(ctx, ref, 0, uint32(len(payload)), buffer)
	if err != nil || !bytes.Equal(body, payload) || fault.modified == 0 || &body[0] != &buffer[0] {
		t.Fatalf("backup read after %d corrupt replies: %q, %v", fault.modified, body, err)
	}
	fault.corruptAll = true
	before := bytes.Clone(buffer)
	body, err = reader.ReadChunkInto(ctx, ref, 0, uint32(len(payload)), buffer)
	if !errors.Is(err, ErrCorrupt) || len(body) != 0 {
		t.Fatalf("backup read with no valid replica: %q, %v", body, err)
	}
	if !bytes.Equal(buffer, before) {
		t.Fatal("unverified backup data reached the caller's buffer")
	}
	fault.missing = true
	body, err = reader.ReadChunk(ctx, ref, 0, uint32(len(payload)))
	if !errors.Is(err, ErrUnavailable) || len(body) != 0 {
		t.Fatalf("read of committed object with missing replicas: %q, %v", body, err)
	}
	if fault.leaderCalls != 0 {
		t.Fatalf("immutable read/stat issued %d leader RPCs", fault.leaderCalls)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	fault.cancelRead = cancel
	if body, err := reader.ReadChunk(canceled, ref, 0, uint32(len(payload))); !errors.Is(err, context.Canceled) || len(body) != 0 {
		t.Fatalf("cancel after replica miss: %q, %v", body, err)
	}
}

func testLiveBackupRead(t *testing.T, ctx context.Context, public Client, ref ChunkRef, payload []byte) {
	t.Helper()
	sdk := public.(*client)
	ref.ChunkID += "-backup"
	if err := sdk.PutChunk(ctx, ref, payload); err != nil {
		t.Fatal(err)
	}
	interrupted := ref
	interrupted.ChunkID += "-delete-interrupted"
	if err := sdk.PutChunk(ctx, interrupted, payload); err != nil {
		t.Fatal(err)
	}
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if err != nil || len(targets) != 3 {
		t.Fatalf("expected three replicas: %+v, %v", targets, err)
	}
	key := fmt.Sprintf("OMNISTORE_IMMUTABLE_TEST_OSD_%d_PID", targets[0].OSDID)
	pid, err := strconv.Atoi(os.Getenv(key))
	if err != nil || pid <= 1 {
		t.Fatalf("set %s to the isolated primary process ID", key)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Kill(); err != nil {
		t.Fatal(err)
	}
	if body, err := sdk.ReadChunk(ctx, ref, 0, uint32(len(payload))); err != nil || string(body) != string(payload) {
		t.Fatalf("backup read after primary exit: %q, %v", body, err)
	}
	checkLiveListVisibility(t, ctx, public, interrupted, uint32(len(payload)), true)
	if info, err := public.Stat(ctx, ref); err != nil || info.Size != uint32(len(payload)) {
		t.Fatalf("stat after primary exit: %+v, %v", info, err)
	}
	if err := sdk.Delete(ctx, interrupted); err == nil {
		t.Fatal("delete succeeded without every replica")
	}
	interruptedTargets, err := sdk.routing.ResolveImmutableReplicas(ctx, interrupted.PoolID, interrupted.ChunkID)
	if err != nil || len(interruptedTargets) != 3 {
		t.Fatalf("resolve interrupted delete: %+v, %v", interruptedTargets, err)
	}
	decision, err := sdk.routing.QueryImmutableDecision(ctx, interrupted.PoolID, interruptedTargets[0].PGID, immutablePlacementEpoch, interrupted.ChunkID)
	if !errors.Is(mapWireError(err), ErrUnavailable) || decision != nil {
		t.Fatalf("expected pending delete to be unavailable, not absent: %+v, %v", decision, err)
	}
	if err := sdk.PutChunk(ctx, interrupted, payload); !errors.Is(err, ErrDeleted) {
		t.Fatalf("put must be fenced while deletion is incomplete: %v", err)
	}
	checkLiveListVisibility(t, ctx, public, interrupted, uint32(len(payload)), true)
	if body, err := public.ReadChunk(ctx, interrupted, 0, uint32(len(payload))); !errors.Is(err, ErrUnavailable) || len(body) != 0 {
		t.Fatalf("read exposed data after durable delete intent: %q, %v", body, err)
	}
	if _, err := public.Stat(ctx, interrupted); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("stat after durable delete intent: %v", err)
	}
}

func TestLiveHeavyweightResumeDelete(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	object := os.Getenv("OMNISTORE_IMMUTABLE_TEST_OBJECT")
	if monitor == "" || object == "" {
		t.Skip("requires the interrupted-delete fixture and a restarted primary")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("set OMNISTORE_IMMUTABLE_TEST_POOL to the isolated pool ID")
	}
	public, err := New(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ref := ChunkRef{PoolID: pool, ChunkID: object + "-backup-delete-interrupted"}
	sdk := public.(*client)
	targets, err := sdk.routing.ResolveImmutableReplicas(ctx, pool, ref.ChunkID)
	if err != nil || len(targets) != 3 {
		t.Fatalf("resolve restarted fixture: %+v, %v", targets, err)
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		decision, err := sdk.routing.QueryImmutableDecision(ctx, pool, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
		if err == nil && decision.GetState() == monitorpb.ImmutableDecisionResult_DELETED {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("delete did not finish without a client retry: %+v, %v", decision, err)
		case <-ticker.C:
		}
	}
	if _, err := public.Stat(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after resumed delete: %v", err)
	}
	if body, err := public.ReadChunk(ctx, ref, 0, 1); !errors.Is(err, ErrNotFound) || len(body) != 0 {
		t.Fatalf("read after resumed delete: %q, %v", body, err)
	}
	checkLiveListVisibility(t, ctx, public, ref, 0, false)
	if err := public.PutChunk(ctx, ref, []byte("public heavyweight client")); !errors.Is(err, ErrDeleted) {
		t.Fatalf("put after resumed delete: %v", err)
	}
}

func liveHeavyweightTransport() string {
	if mode := os.Getenv("OMNISTORE_IMMUTABLE_TEST_TRANSPORT"); mode != "" {
		return mode
	}
	return "tcp"
}
