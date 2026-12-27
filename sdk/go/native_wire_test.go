package omnistore

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

func TestNativeCloseCancelsAndDrainsActiveOperations(t *testing.T) {
	client := &nativeClient{
		base: &client{tracer: tracer, transport: transport.NewDataRPC(nil, nil)},
		ids:  immutable.NewChunkIDAllocator(time.Second, nil), requests: make(map[*context.CancelFunc]struct{}),
	}
	started, canceled, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- client.run(context.Background(), "native_put", 0, nil, func(ctx context.Context, _ *int) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-release
			return ctx.Err()
		})
	}()
	<-started
	go func() {
		defer close(finished)
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	}()
	<-canceled
	select {
	case <-finished:
		t.Error("Close returned before active operation drained")
	default:
	}
	close(release)
	if err := <-result; err != context.Canceled {
		t.Fatalf("canceled operation: %v", err)
	}
	<-finished
}

func TestNativeWireAfterRestart(t *testing.T) {
	file := os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES")
	if file == "" {
		t.Skip("requires recovered native OSD replicas")
	}
	encoded, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var refs struct{ Live, Deleted NativeChunkRef }
	if err := json.Unmarshal(encoded, &refs); err != nil {
		t.Fatal(err)
	}
	client, err := newClient(Config{Monitors: strings.Split(os.Getenv("OMNISTORE_E2E_MONITORS"), ","),
		DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"), RequestTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, item := range []struct {
		ref  NativeChunkRef
		want syscall.Errno
	}{{refs.Live, syscall.EEXIST}, {refs.Deleted, syscall.ESTALE}} {
		placement, err := client.routing.PlaceChunk(ctx, item.ref.PoolID, uint64(item.ref.ChunkID))
		if err != nil {
			t.Fatal(err)
		}
		targets := placement.Replicas()
		if err := immutable.ValidateTargets(targets); err != nil {
			t.Fatal(err)
		}
		for _, target := range targets {
			request := immutable.NativeRequest(target, uint64(item.ref.ChunkID), datapb.NativeChunkRequest_PUT)
			check := func(want syscall.Errno) {
				t.Helper()
				var reply datapb.NativeChunkReply
				if err := client.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_native_chunk", request, &reply); err != nil || reply.State != -int32(want) {
					t.Fatalf("OSD=%d chunk=%d status=%d want=%d err=%v", target.OSDID, item.ref.ChunkID, reply.State, -int32(want), err)
				}
			}
			check(item.want)
			request.Epoch = 0
			check(syscall.EAGAIN)
			request.Epoch = immutable.Epoch
			request.TargetOsd = 0
			check(syscall.EAGAIN)
			request.TargetOsd = target.OSDID
			request.ChunkId = 0
			check(syscall.EINVAL)
		}
	}
}

func TestImmutableRejectsStringKeyRPC(t *testing.T) {
	if os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES") == "" {
		t.Skip("requires an isolated native cluster")
	}
	sdk, err := newClient(Config{Monitors: strings.Split(os.Getenv("OMNISTORE_E2E_MONITORS"), ","),
		DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"), RequestTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	placement, err := sdk.routing.PlaceChunk(ctx, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range placement.Replicas() {
		request := &datapb.ReadRequest{PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte("old-key"), Length: 1}
		var reply datapb.ReadReply
		err := sdk.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_read", request, &reply)
		if err != nil || reply.State != -int32(syscall.ENOTSUP) {
			t.Fatalf("OSD %d string-key Read: state=%d, error=%v", target.OSDID, reply.State, err)
		}
	}
}

func TestNativeWriteOnceLostTCPAck(t *testing.T) {
	if os.Getenv("OMNISTORE_NATIVE_E2E_REFERENCES") == "" || os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT") != "tcp" {
		t.Skip("requires an isolated native TCP cluster")
	}
	configured, err := NewNative(Config{Monitors: strings.Split(os.Getenv("OMNISTORE_E2E_MONITORS"), ","),
		DataTransport: "tcp", RequestTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	client := configured.(*nativeClient)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline, _ := ctx.Deadline()
	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	proxy := transport.Endpoint{Transport: transport.TCP, Address: "127.0.0.1", Port: uint16(listener.Addr().(*net.TCPAddr).Port)}
	forwarded := make(chan error, 1)
	const pool = 2
	var first uint64
	var firstTargets []routing.Target
	var dropped error
	payload := []byte("durable native PUT interrupted after OSD reply")
	write := func(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
		if request.ChunkId != first || target.OSDID != firstTargets[0].OSDID {
			return client.call(ctx, target, request, &datapb.NativeChunkReply{}, "native_put", "put")
		}
		for _, endpoint := range target.Endpoints {
			if endpoint.Transport == transport.TCP {
				address := net.JoinHostPort(endpoint.Address, strconv.Itoa(int(endpoint.Port)))
				go func() { forwarded <- dropNativeTCPReply(listener, address, deadline) }()
				target.Endpoints = []transport.Endpoint{proxy}
				dropped = client.call(ctx, target, request, &datapb.NativeChunkReply{}, "native_put", "put")
				return dropped
			}
		}
		return transport.ErrNoEndpoint
	}
	var abandoned []immutable.AbandonedID
	second, retries, err := immutable.WriteOnce(ctx, pool, payload, 2, client.ids.Next,
		func(ctx context.Context, id uint64) ([]routing.Target, error) {
			targets, err := client.place(ctx, NativeChunkRef{PoolID: pool, ChunkID: ChunkID(id)}, "native_put")
			if err != nil {
				t.Fatalf("resolve placement before fault injection: %v", err)
			}
			if len(targets) != 3 || targets[0].ImmutableWriteAcks != 3 {
				t.Fatalf("lost ACK test requires three durable replicas: %+v", targets)
			}
			for _, target := range targets {
				request := immutable.NativeRequest(target, id, datapb.NativeChunkRequest_STAT)
				for {
					err = client.call(ctx, target, request, &datapb.NativeChunkReply{}, "native_stat", "stat")
					var state *status.StatusError
					if errors.As(err, &state) && state.Status == status.StatusNotFound {
						break
					}
					if !errors.As(err, &state) || state.Status != status.StatusRetryLater {
						t.Fatalf("expected a fresh ID on OSD %d before fault injection: %v", target.OSDID, err)
					}
					select {
					case <-ctx.Done():
						t.Fatalf("OSD %d did not become ready before fault injection: %v", target.OSDID, ctx.Err())
					case <-time.After(100 * time.Millisecond):
					}
				}
			}
			if first == 0 {
				first, firstTargets = id, targets
			}
			return targets, nil
		}, nil, write, func(checksum func()) { checksum() }, func(value immutable.AbandonedID) { abandoned = append(abandoned, value) }, nil)
	if len(abandoned) != 1 || abandoned[0].PoolID != pool || abandoned[0].ChunkID != first ||
		!abandoned[0].MayHaveData || abandoned[0].IDConflict || !errors.Is(abandoned[0].Err, transport.ErrUnknownOutcome) {
		t.Fatalf("lost ACK must report only its unpublished ID with possible replicas: %+v", abandoned)
	}
	if err != nil || retries != 1 || second <= first || !errors.Is(dropped, transport.ErrUnknownOutcome) {
		t.Fatalf("expected a fresh ID after a lost ACK: first=%d final=%d retries=%d dropped=%v err=%v",
			first, second, retries, dropped, err)
	}
	if err := <-forwarded; err != nil {
		t.Fatal(err)
	}
	for _, target := range firstTargets {
		request := immutable.NativeRequest(target, first, datapb.NativeChunkRequest_READ)
		request.Length = uint64(len(payload))
		var reply datapb.NativeChunkReply
		if err := client.call(ctx, target, request, &reply, "native_read", "read"); err != nil || string(reply.Data) != string(payload) {
			t.Fatalf("abandoned ID %d must be readable on OSD %d: %v", first, target.OSDID, err)
		}
	}
	buffer := make([]byte, len(payload))
	if n, err := client.ReadAt(ctx, NativeChunkRef{PoolID: pool, ChunkID: ChunkID(second)}, 0, buffer); err != nil || n != len(payload) || string(buffer) != string(payload) {
		t.Fatalf("retried ID %d must be readable: n=%d err=%v", second, n, err)
	}
	for _, id := range []uint64{first, second} {
		if err := client.DeleteChunk(ctx, NativeChunkRef{PoolID: pool, ChunkID: ChunkID(id)}); err != nil {
			t.Fatal(err)
		}
	}
}

func dropNativeTCPReply(listener *net.TCPListener, address string, deadline time.Time) error {
	client, err := listener.AcceptTCP()
	if err != nil {
		return err
	}
	defer client.Close()
	dialer := net.Dialer{Deadline: deadline}
	upstream, err := dialer.Dial("tcp", address)
	if err != nil {
		return err
	}
	if err := upstream.SetDeadline(deadline); err != nil {
		_ = upstream.Close()
		return err
	}
	written := make(chan struct{})
	go func() {
		_, _ = io.Copy(upstream, client)
		close(written)
	}()
	var reply [1]byte
	_, err = io.ReadFull(upstream, reply[:])
	_ = upstream.Close()
	_ = client.Close()
	<-written
	return err
}

func BenchmarkMonitorAllocateChunkIDRange(b *testing.B) {
	if os.Getenv("OMNISTORE_IMMUTABLE_PERF_MONITOR_BENCH") != "1" {
		b.Skip("burns ID ranges; requires a disposable V3 Monitor")
	}
	client, err := newClient(Config{Monitors: strings.Split(os.Getenv("OMNISTORE_E2E_MONITORS"), ","),
		DataTransport: "tcp", RequestTimeout: 5 * time.Second})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	var last uint64
	b.ReportAllocs()
	for b.Loop() {
		start, end, err := client.routing.AllocateChunkIDRange(ctx)
		if err != nil || start <= last || end-start != 65535 {
			b.Fatalf("unexpected range [%d,%d] after %d: %v", start, end, last, err)
		}
		last = end
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ranges/s")
}
