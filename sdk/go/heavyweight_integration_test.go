package omnistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"omnistorage/sdk/go/internal/ec"
	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

type liveBarriers string

func (barriers liveBarriers) signal(t *testing.T, name string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(string(barriers), name), nil, 0600); err != nil {
		t.Fatal(err)
	}
}

func (barriers liveBarriers) wait(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(filepath.Join(string(barriers), name)); err == nil {
			return
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", name, ctx.Err())
		case <-ticker.C:
		}
	}
}

func TestLiveMonitorRestartPreservesImmutablePlacementAndIDs(t *testing.T) {
	barriers := liveBarriers(os.Getenv("OMNISTORE_MONITOR_RESTART_TEST_BARRIERS"))
	if barriers == "" {
		t.Skip("requires an isolated single-Monitor cluster and restart runner")
	}
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if monitor == "" || err != nil || pool == 0 {
		t.Fatal("requires an isolated Monitor and Immutable 3/3 pool")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	config := Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 5, RequestTimeout: 2 * time.Second}
	client, err := NewNative(config)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sdk := client.(*nativeClient)
	payload := bytes.Repeat([]byte("stored before Monitor restart"), 4096)
	ref, err := client.PutChunk(ctx, pool, payload)
	if err != nil {
		t.Fatal(err)
	}
	targets, err := sdk.place(ctx, ref, "native_read")
	if err != nil || len(targets) != 3 || targets[0].ImmutableCopies != 3 || targets[0].ImmutableWriteAcks != 3 || targets[0].Erasure.Supported() {
		t.Fatalf("expected live 3/3 placement: %v, %v", targets, err)
	}
	beforeStart, beforeEnd, err := sdk.base.routing.AllocateChunkIDRange(ctx)
	if err != nil || beforeStart <= uint64(ref.ChunkID) || beforeEnd < beforeStart {
		t.Fatalf("invalid pre-restart reservation [%d,%d]: %v", beforeStart, beforeEnd, err)
	}
	barriers.signal(t, "client-ready")
	barriers.wait(t, ctx, "monitor-stopped")
	offline, stop := context.WithTimeout(ctx, 2*time.Second)
	start, end, err := sdk.base.routing.AllocateChunkIDRange(offline)
	stop()
	if err == nil || start != 0 || end != 0 {
		t.Fatalf("allocation while single Monitor is stopped returned [%d,%d]: %v", start, end, err)
	}
	for _, target := range targets {
		request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
		request.Length = uint64(len(payload))
		var reply datapb.NativeChunkReply
		if err := sdk.call(ctx, target, request, &reply, "native_read", "read"); err != nil || !bytes.Equal(reply.Data, payload) {
			t.Fatalf("OSD %d did not serve the acknowledged bytes with Monitor offline: %v", target.OSDID, err)
		}
	}
	barriers.signal(t, "offline-verified")
	barriers.wait(t, ctx, "monitor-restarted")
	afterStart, afterEnd, err := sdk.base.routing.AllocateChunkIDRange(ctx)
	if err != nil || afterStart <= beforeEnd || afterEnd < afterStart {
		t.Fatalf("same SDK did not recover allocation or reused pre-crash range [%d,%d]: [%d,%d], %v",
			beforeStart, beforeEnd, afterStart, afterEnd, err)
	}
	fresh, err := NewNative(config)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	restored, err := fresh.(*nativeClient).place(ctx, ref, "native_read")
	if err != nil || !reflect.DeepEqual(restored, targets) {
		t.Fatalf("fresh routing has different placement after restart: before=%+v after=%+v err=%v", targets, restored, err)
	}
	data := make([]byte, len(payload))
	if count, err := fresh.ReadAt(ctx, ref, 0, data); err != nil || count != len(payload) || !bytes.Equal(data, payload) {
		t.Fatalf("fresh SDK could not read pre-crash data: bytes=%d err=%v", count, err)
	}
	newPayload := []byte("stored after Monitor restart")
	newRef, err := fresh.PutChunk(ctx, pool, newPayload)
	if err != nil || uint64(newRef.ChunkID) <= afterEnd {
		t.Fatalf("fresh SDK did not allocate beyond [%d,%d]: ref=%+v err=%v", afterStart, afterEnd, newRef, err)
	}
	if count, err := fresh.ReadAt(ctx, newRef, 0, data[:len(newPayload)]); err != nil || count != len(newPayload) || !bytes.Equal(data[:count], newPayload) {
		t.Fatalf("post-restart write did not read back: bytes=%d err=%v", count, err)
	}
	for _, chunk := range []NativeChunkRef{ref, newRef} {
		if err := fresh.DeleteChunk(ctx, chunk); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("Monitor outage preserved all three replicas; reserved ranges before [%d,%d] and after [%d,%d], new ID %d",
		beforeStart, beforeEnd, afterStart, afterEnd, newRef.ChunkID)
}

func TestLiveRDMAReadAfterOSDRestart(t *testing.T) {
	monitor, barriers := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR"), os.Getenv("OMNISTORE_RDMA_TEST_BARRIERS")
	if monitor == "" || barriers == "" || liveHeavyweightTransport() != "rdma" {
		t.Skip("requires an isolated RDMA cluster and restart runner")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Immutable pool ID")
	}
	public, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: "rdma", MaxRetries: 8, RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte{0x29, 0x30, 0x31, 0x53}, 1<<20)
	ref, err := public.PutChunk(ctx, pool, payload)
	if err != nil {
		t.Fatal(err)
	}
	sdk := public.(*nativeClient)
	findPeer := func() (routing.Target, error) {
		targets, err := sdk.place(ctx, ref, "native_read")
		if err != nil {
			return routing.Target{}, err
		}
		for _, target := range targets {
			if target.OSDID == 1 {
				for _, endpoint := range target.Endpoints {
					if endpoint.Transport == transport.RDMA {
						target.Endpoints = []transport.Endpoint{endpoint}
						return target, nil
					}
				}
			}
		}
		return routing.Target{}, transport.ErrNoEndpoint
	}
	read := func(target routing.Target) error {
		request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
		request.Length = uint64(len(payload))
		var reply datapb.NativeChunkReply
		if err := sdk.call(ctx, target, request, &reply, "native_read", "read"); err != nil {
			return err
		}
		if !bytes.Equal(reply.Data, payload) {
			t.Fatalf("direct read from OSD %d did not match acknowledged payload: bytes=%d", target.OSDID, len(reply.Data))
		}
		return nil
	}
	peer, err := findPeer()
	if err != nil {
		t.Fatal(err)
	}
	if err := read(peer); err != nil {
		t.Fatalf("warm direct RDMA read: %v", err)
	}
	liveBarriers(barriers).signal(t, "client-ready")
	liveBarriers(barriers).wait(t, ctx, "peer-stopped")
	if err := read(peer); !errors.Is(err, transport.ErrUnknownOutcome) && !errors.Is(err, transport.ErrConnect) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected transport failure for stopped OSD: %v", err)
	} else {
		t.Logf("old endpoint failed after process death: %v", err)
	}
	data := make([]byte, len(payload))
	if count, err := public.ReadAt(ctx, ref, 0, data); err != nil || count != len(payload) || !bytes.Equal(data, payload) {
		t.Fatalf("degraded public read: bytes=%d err=%v", count, err)
	}
	liveBarriers(barriers).signal(t, "failure-observed")
	liveBarriers(barriers).wait(t, ctx, "peer-restarted")
	for {
		reopened, err := findPeer()
		if err == nil {
			if reopened.Endpoints[0] != peer.Endpoints[0] {
				t.Fatalf("expected restart on the same endpoint: got %v, want %v", reopened.Endpoints[0], peer.Endpoints[0])
			}
			err = read(reopened)
			if err == nil {
				t.Logf("same SDK verified restarted replica at unchanged endpoint %v", peer.Endpoints[0])
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("restarted replica did not serve its acknowledged payload: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := public.DeleteChunk(ctx, ref); err != nil {
		t.Fatal(err)
	}
}

func TestLiveHeavyweightPublicAPI(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" {
		t.Skip("requires an isolated Immutable cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Immutable pool ID")
	}
	registry := prometheus.NewRegistry()
	public, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(),
		MaxRetries: 4, MetricsRegisterer: registry})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("write once\x00"), 4097)
	ref, err := public.PutChunk(ctx, pool, payload)
	if err != nil {
		t.Fatal(err)
	}
	sdk := public.(*nativeClient)
	targets, err := sdk.place(ctx, ref, "native_read")
	if err != nil {
		t.Fatal(err)
	}
	if configured := os.Getenv("OMNISTORE_IMMUTABLE_TEST_REPLICAS"); configured != "" {
		if expected, err := strconv.Atoi(configured); err != nil || len(targets) != expected {
			t.Fatalf("placement has %d replicas, wanted %s", len(targets), configured)
		}
	}
	for _, target := range targets {
		read := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
		read.Length = uint64(len(payload))
		var contents datapb.NativeChunkReply
		if err := sdk.call(ctx, target, read, &contents, "native_read", "read"); err != nil || !bytes.Equal(contents.Data, payload) {
			t.Fatalf("OSD %d: did not find the acknowledged payload: %v", target.OSDID, err)
		}
		request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_DELETE)
		request.Epoch = 0
		reply := &datapb.NativeChunkReply{}
		err := sdk.base.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_native_chunk", request, reply)
		if err != nil || reply.GetState() != -int32(syscall.EAGAIN) {
			t.Fatalf("OSD %d accepted stale epoch: state=%d, %v", target.OSDID, reply.GetState(), err)
		}
	}
	data := make([]byte, len(payload))
	if count, err := public.ReadAt(ctx, ref, 0, data); err != nil || count != len(payload) || !bytes.Equal(data, payload) {
		t.Fatalf("read after stale epoch: count=%d, err=%v", count, err)
	}
	if err := public.DeleteChunk(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := public.StatChunk(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after deletion: %v", err)
	}
	metrics, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range metrics {
		if metric.GetName() == "omnistore_sdk_request_size_bytes" {
			return
		}
	}
	t.Fatal("request size metrics not registered")
}

func TestLiveQuorumClientExitAndRepair(t *testing.T) {
	phase := os.Getenv("OMNISTORE_QUORUM_TEST_PHASE")
	if phase == "" {
		t.Skip("requires an isolated three-replica quorum cluster")
	}
	poolID, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	refFile := os.Getenv("OMNISTORE_QUORUM_TEST_REF_FILE")
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if err != nil || poolID == 0 || refFile == "" || monitor == "" {
		t.Fatal("requires an isolated monitor, quorum pool and reference file")
	}
	public, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("quorum payload\x00"), 8192)
	sdk := public.(*nativeClient)
	if phase == "write" {
		ref, err := sdk.PutChunkWithIntent(ctx, poolID, payload, func(_ context.Context, attempt NativeWriteAttempt) error {
			return os.WriteFile(refFile+".intent", []byte(strconv.FormatUint(uint64(attempt.Ref.ChunkID), 10)), 0600)
		})
		if err != nil {
			t.Fatal(err)
		}
		for index := range payload {
			payload[index] = 0
		}
		if err := os.WriteFile(refFile, []byte(strconv.FormatUint(uint64(ref.ChunkID), 10)), 0600); err != nil {
			t.Fatal(err)
		}
		t.Logf("durable quorum returned for chunk %d; killing the writer without closing the SDK", ref.ChunkID)
		t.Fatal(syscall.Kill(os.Getpid(), syscall.SIGKILL))
	}
	text, err := os.ReadFile(refFile)
	if err != nil {
		t.Fatal(err)
	}
	chunkID, err := strconv.ParseUint(string(text), 10, 64)
	if err != nil || chunkID == 0 {
		t.Fatalf("invalid persisted reference: %q", text)
	}
	ref := NativeChunkRef{PoolID: poolID, ChunkID: ChunkID(chunkID)}
	if phase == "read" {
		buffer := make([]byte, len(payload))
		if count, err := public.ReadAt(ctx, ref, 0, buffer); err != nil || count != len(payload) || !bytes.Equal(buffer, payload) {
			t.Fatalf("read after writer exit and OSD loss: count=%d, err=%v", count, err)
		}
		return
	}
	if phase != "repair" {
		t.Fatalf("unknown phase %q", phase)
	}
	for {
		sdk.base.routing.Invalidate(poolID)
		targets, err := sdk.place(ctx, ref, "native_read")
		if err == nil && len(targets) == 3 && targets[0].ImmutableWriteAcks == 2 {
			for _, target := range targets {
				request := immutable.NativeRequest(target, chunkID, datapb.NativeChunkRequest_READ)
				request.Length = uint64(len(payload))
				var reply datapb.NativeChunkReply
				err = sdk.call(ctx, target, request, &reply, "native_read", "read")
				if err != nil {
					err = fmt.Errorf("OSD %d: %w", target.OSDID, err)
					break
				}
				if !bytes.Equal(reply.Data, payload) {
					t.Fatalf("OSD %d returned incorrect repaired content", target.OSDID)
				}
			}
			if err == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("three replicas did not converge: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := public.DeleteChunk(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := public.StatChunk(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stat after quorum delete: %v", err)
	}
}

func TestLiveErasureDurability(t *testing.T) {
	phase := os.Getenv("OMNISTORE_EC_TEST_PHASE")
	if phase == "" {
		t.Skip("requires an isolated EC cluster")
	}
	poolID, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	refFile := os.Getenv("OMNISTORE_EC_TEST_REF_FILE")
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if err != nil || poolID == 0 || refFile == "" || monitor == "" {
		t.Fatal("requires an isolated monitor, EC pool and reference file")
	}
	registry := prometheus.NewRegistry()
	client, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 2,
		MetricsRegisterer: registry})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	payload := make([]byte, 384*1024+13)
	for index := range payload {
		payload[index] = byte((index*23 + index/1307) % 251)
	}
	sdk := client.(*nativeClient)
	if phase == "write" || phase == "restart" || phase == "repair" {
		for {
			sdk.base.routing.Invalidate(poolID)
			targets, readyErr := sdk.place(ctx, NativeChunkRef{PoolID: poolID, ChunkID: ^ChunkID(0)}, "native_read")
			for _, target := range targets {
				probe := immutable.NativeRequest(target, ^uint64(0), datapb.NativeChunkRequest_STAT)
				var reply datapb.NativeChunkReply
				probeErr := sdk.call(ctx, target, probe, &reply, "native_read", "stat")
				if reply.GetState() != -int32(syscall.ENOENT) {
					readyErr = fmt.Errorf("OSD %d: expected NotFound from ready EC PG, got %v", target.OSDID, probeErr)
					break
				}
			}
			if readyErr == nil && len(targets) >= 3 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("EC PG did not become ready on all targets: %v", readyErr)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	var ref NativeChunkRef
	if phase == "write" {
		ref, err = client.PutChunk(ctx, poolID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(refFile, []byte(strconv.FormatUint(uint64(ref.ChunkID), 10)), 0600); err != nil {
			t.Fatal(err)
		}
	} else {
		text, err := os.ReadFile(refFile)
		if err != nil {
			t.Fatal(err)
		}
		chunkID, err := strconv.ParseUint(string(text), 10, 64)
		if err != nil || chunkID == 0 {
			t.Fatalf("invalid persisted reference: %q", text)
		}
		ref = NativeChunkRef{PoolID: poolID, ChunkID: ChunkID(chunkID)}
	}
	if phase == "insufficient" {
		for _, span := range []struct{ offset, length uint32 }{{0, uint32(len(payload))}, {4093, 192 * 1024}} {
			sentinel := bytes.Repeat([]byte{0xa5}, int(span.length))
			output := append([]byte(nil), sentinel...)
			n, err := client.ReadAt(ctx, ref, span.offset, output)
			if n != 0 || !errors.Is(err, ErrUnavailable) || !bytes.Equal(output, sentinel) {
				t.Fatalf("read below K: offset=%d bytes=%d error=%v destination unchanged=%t", span.offset, n, err, bytes.Equal(output, sentinel))
			}
		}
		return
	}
	output := make([]byte, len(payload))
	if n, err := client.ReadAt(ctx, ref, 0, output); err != nil || n != len(payload) || !bytes.Equal(output, payload) {
		t.Fatalf("%s full read: bytes=%d error=%v", phase, n, err)
	}
	const offset, length = 4093, 192 * 1024
	if n, err := client.ReadAt(ctx, ref, offset, output[:length]); err != nil || n != length || !bytes.Equal(output[:length], payload[offset:offset+length]) {
		t.Fatalf("%s range read: bytes=%d error=%v", phase, n, err)
	}
	stages := map[string]uint64{}
	metrics, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range metrics {
		if family.GetName() != "omnistore_sdk_stage_duration_seconds" {
			continue
		}
		for _, sample := range family.GetMetric() {
			for _, label := range sample.GetLabel() {
				if label.GetName() == "stage" {
					stages[label.GetValue()] += sample.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	if (phase == "write" && (stages["ec_encode"] != 1 || stages["ec_decode"] != 0)) ||
		(phase == "degraded" && stages["ec_decode"] == 0) {
		t.Fatalf("%s EC coding samples: %v", phase, stages)
	}
	if phase == "degraded" {
		if ref, err := client.PutChunk(ctx, poolID, payload); err == nil || ref != (NativeChunkRef{}) {
			t.Fatalf("EC write published without every fragment: ref=%+v error=%v", ref, err)
		}
		return
	}
	if phase != "write" && phase != "restart" && phase != "repair" {
		t.Fatalf("unknown phase %q", phase)
	}
	targets, err := sdk.place(ctx, ref, "native_read")
	if err != nil || len(targets) == 0 {
		t.Fatalf("EC placement: targets=%d error=%v", len(targets), err)
	}
	layout, err := ec.NewLayout(targets[0].Erasure, len(payload))
	if err != nil || layout.FragmentCount() != len(targets) {
		t.Fatalf("invalid EC layout for %d targets: %v", len(targets), err)
	}
	fragments, err := layout.Encode(payload)
	if err != nil {
		t.Fatal(err)
	}
	for slot, target := range targets {
		request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
		request.Length = uint64(layout.FragmentSize())
		for {
			var reply datapb.NativeChunkReply
			err := sdk.call(ctx, target, request, &reply, "native_read", "read")
			if err == nil {
				if !bytes.Equal(reply.Data, fragments[slot]) || reply.Fragment == nil || reply.Fragment.Slot != uint32(slot) {
					t.Fatalf("%s slot %d on OSD %d: incorrect fragment bytes or identity", phase, slot, target.OSDID)
				}
				break
			}
			if phase != "repair" || slot != 0 {
				t.Fatalf("%s slot %d on OSD %d: did not find the acknowledged fragment: %v", phase, slot, target.OSDID, err)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("OSD %d did not repair the first data fragment: %v", target.OSDID, err)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	if phase != "write" {
		if err := client.DeleteChunk(ctx, ref); err != nil {
			t.Fatal(err)
		}
		if _, err := client.StatChunk(ctx, ref); !errors.Is(err, ErrNotFound) {
			t.Fatalf("stat after EC deletion: %v", err)
		}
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
	leader, err := routes.Resolve(ctx, pool, ref.ChunkID)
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

func TestLiveReclaimWriteAttempt(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" || os.Getenv("OMNISTORE_RECLAIM_TEST") != "1" {
		t.Skip("requires an isolated write attempt test pool")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated pool ID")
	}
	public, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), MaxRetries: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	client := public.(NativeIntentClient)
	sdk := public.(*nativeClient)
	probeID := ^ChunkID(0)
	for {
		sdk.base.routing.Invalidate(pool)
		targets, readyErr := sdk.place(ctx, NativeChunkRef{PoolID: pool, ChunkID: probeID}, "native_stat")
		for _, target := range targets {
			probe := immutable.NativeRequest(target, uint64(probeID), datapb.NativeChunkRequest_STAT)
			var reply datapb.NativeChunkReply
			if err := sdk.call(ctx, target, probe, &reply, "native_stat", "stat"); reply.GetState() != -int32(syscall.ENOENT) {
				readyErr = fmt.Errorf("OSD %d: expected NotFound from a ready PG, got %v", target.OSDID, err)
				break
			}
		}
		if readyErr == nil && len(targets) == 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("placement did not become ready on all three OSDs: %v", readyErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
	var recorded NativeWriteAttempt
	payload := bytes.Repeat([]byte("owned attempt"), 1025)
	journalPath := os.Getenv("OMNISTORE_RECLAIM_TEST_JOURNAL")
	interrupted := os.Getenv("OMNISTORE_RECLAIM_TEST_INTERRUPTED")
	if interrupted != "" && interrupted != "start" && interrupted != "resume" {
		t.Fatal("interruption phase must be start or resume")
	}
	if interrupted == "resume" || os.Getenv("OMNISTORE_RECLAIM_TEST_RESTARTED") == "1" {
		data, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &recorded); err != nil || recorded.Ref.PoolID != pool {
			t.Fatalf("unexpected recovered journal: pool=%d, err=%v", recorded.Ref.PoolID, err)
		}
		if interrupted == "resume" {
			verifyInterruptedReclaim(t, ctx, sdk, recorded, payload)
			if err := client.ReclaimChunkAttempt(ctx, recorded); err != nil {
				t.Fatalf("resume interrupted reclaim: %v", err)
			}
		}
		verifyLiveReclaimFence(t, ctx, sdk, recorded, payload)
		return
	}
	ref, err := client.PutChunkWithIntent(ctx, pool, payload, func(_ context.Context, attempt NativeWriteAttempt) error {
		if attempt.AttemptID == ([16]byte{}) {
			return errors.New("registered attempt has no identity")
		}
		recorded = attempt
		if journalPath != "" {
			data, err := json.Marshal(attempt)
			if err != nil {
				return err
			}
			return os.WriteFile(journalPath, data, 0600)
		}
		return nil
	})
	if err != nil || ref != recorded.Ref {
		t.Fatalf("write or journal mismatch: ref=%v, err=%v", ref, err)
	}
	if interrupted == "start" {
		if journalPath == "" {
			t.Fatal("interruption requires an attempt journal")
		}
		if err := client.ReclaimChunkAttempt(ctx, recorded); err == nil {
			t.Fatal("reclaim was acknowledged despite the injected crash")
		} else {
			t.Logf("reclaim was not acknowledged: %v", err)
		}
		return
	}
	legacy := recorded
	legacy.AttemptID = [16]byte{}
	if err := client.ReclaimChunkAttempt(ctx, legacy); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("unowned journal entry: %v", err)
	}
	foreign := recorded
	foreign.AttemptID[0] ^= 0xff
	if err := client.ReclaimChunkAttempt(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, len(payload))
	if n, err := client.ReadAt(ctx, ref, 0, buffer); err != nil || n != len(payload) || !bytes.Equal(buffer, payload) {
		t.Fatalf("foreign reclaim affected the data: bytes=%d, err=%v", n, err)
	}
	for retry := 0; retry < 2; retry++ {
		if err := client.ReclaimChunkAttempt(ctx, recorded); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.StatChunk(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("owned data remained visible after reclaim: %v", err)
	}
}

func verifyInterruptedReclaim(t *testing.T, ctx context.Context, sdk *nativeClient, attempt NativeWriteAttempt, payload []byte) {
	t.Helper()
	osd, err := strconv.ParseInt(os.Getenv("OMNISTORE_RECLAIM_TEST_CRASHED_OSD"), 10, 32)
	if err != nil || osd <= 0 {
		t.Fatal("set the OSD whose reclaim was interrupted")
	}
	targets, err := sdk.place(ctx, attempt.Ref, "native_stat")
	if err != nil {
		t.Fatal(err)
	}
	if err := attempt.checkPlacement(targets); err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		if target.OSDID != int32(osd) {
			continue
		}
		if target.Erasure.Supported() || target.ImmutableCopies != 3 || target.ImmutableWriteAcks != 3 {
			t.Fatal("the interrupted reclaim probe uses a 3/3 pool")
		}
		chunk := uint64(attempt.Ref.ChunkID)
		read := immutable.NativeRequest(target, chunk, datapb.NativeChunkRequest_READ)
		read.Length = uint64(len(payload))
		var reply datapb.NativeChunkReply
		if err := sdk.call(ctx, target, read, &reply, "native_read", "read"); reply.GetState() != -int32(syscall.ENOENT) || len(reply.Data) != 0 {
			t.Fatalf("persisted fence did not hide the interrupted attempt: state=%d, bytes=%d, err=%v", reply.GetState(), len(reply.Data), err)
		}
		write := immutable.NativeRequest(target, chunk, datapb.NativeChunkRequest_OWNED_PUT)
		write.AttemptId = attempt.AttemptID[:]
		write.Data = payload
		write.Crc32CLe = make([]byte, 4)
		binary.LittleEndian.PutUint32(write.Crc32CLe, crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
		reply.Reset()
		if err := sdk.call(ctx, target, write, &reply, "native_put", "put"); !errors.Is(err, ErrDeleted) {
			t.Fatalf("interrupted reclaim fence did not survive restart: %v", err)
		}
		t.Logf("OSD %d: durable reclaim fence survived the crash before deleting the payload", osd)
		return
	}
	t.Fatalf("interrupted OSD %d not in placement", osd)
}

func verifyLiveReclaimFence(t *testing.T, ctx context.Context, sdk *nativeClient, attempt NativeWriteAttempt, payload []byte) {
	t.Helper()
	targets, err := sdk.place(ctx, attempt.Ref, "native_stat")
	if err != nil {
		t.Fatal(err)
	}
	if err := attempt.checkPlacement(targets); err != nil {
		t.Fatal(err)
	}
	content := sha256.Sum256(payload)
	crcTable := crc32.MakeTable(crc32.Castagnoli)
	for slot, target := range targets {
		chunkID := uint64(attempt.Ref.ChunkID)
		stat := immutable.NativeRequest(target, chunkID, datapb.NativeChunkRequest_STAT)
		var reply datapb.NativeChunkReply
		if err := sdk.call(ctx, target, stat, &reply, "native_stat", "stat"); reply.GetState() != -int32(syscall.ENOENT) {
			t.Fatalf("OSD %d: expected NotFound after reclaim, state=%d, err=%v", target.OSDID, reply.GetState(), err)
		}
		ops := []datapb.NativeChunkRequest_Operation{datapb.NativeChunkRequest_OWNED_PUT}
		if target.Erasure.Supported() || target.ImmutableWriteAcks < target.ImmutableCopies {
			ops = []datapb.NativeChunkRequest_Operation{datapb.NativeChunkRequest_OWNED_PREPARE,
				datapb.NativeChunkRequest_OWNED_COMMIT, datapb.NativeChunkRequest_OWNED_REPAIR}
		}
		for _, op := range ops {
			request := immutable.NativeRequest(target, chunkID, op)
			request.AttemptId = attempt.AttemptID[:]
			body := payload
			if target.Erasure.Supported() {
				layout, err := ec.NewLayout(target.Erasure, len(payload))
				if err != nil {
					t.Fatal(err)
				}
				fragments, err := layout.Encode(payload)
				if err != nil {
					t.Fatal(err)
				}
				body = fragments[slot]
				request.Fragment = &datapb.EcFragment{LayoutVersion: ec.LayoutVersion, Slot: uint32(slot),
					OriginalSize: uint32(len(payload)), ContentId: content[:]}
			}
			if op != datapb.NativeChunkRequest_OWNED_COMMIT {
				request.Data = body
			}
			const checksumBlock = 32 * 1024
			for offset := 0; offset < len(body); offset += checksumBlock {
				end := offset + checksumBlock
				if end > len(body) {
					end = len(body)
				}
				request.Crc32CLe = binary.LittleEndian.AppendUint32(request.Crc32CLe, crc32.Checksum(body[offset:end], crcTable))
			}
			if op == datapb.NativeChunkRequest_OWNED_COMMIT || op == datapb.NativeChunkRequest_OWNED_REPAIR {
				request.Length = uint64(len(body))
				certificateSize := int(target.ImmutableWriteAcks)
				if target.Erasure.Supported() {
					certificateSize = len(targets)
				}
				for _, member := range targets[:certificateSize] {
					request.PreparedOsds = append(request.PreparedOsds, member.OSDID)
				}
			}
			reply.Reset()
			if err := sdk.call(ctx, target, request, &reply, "native_put", "put"); !errors.Is(err, ErrDeleted) {
				t.Fatalf("OSD %d did not fence replayed %v after restart: %v", target.OSDID, op, err)
			}
		}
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

func liveHeavyweightTransport() string {
	if mode := os.Getenv("OMNISTORE_IMMUTABLE_TEST_TRANSPORT"); mode != "" {
		return mode
	}
	return "tcp"
}
