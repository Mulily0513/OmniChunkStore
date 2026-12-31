//go:build omnistore_rdma && cgo && linux
// +build omnistore_rdma,cgo,linux

package datardma

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

func TestDeadlineAfterNativeHandoffDoesNotRetry(t *testing.T) {
	for _, handedOff := range []bool{false, true} {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		submitted := make(chan struct{})
		if handedOff {
			close(submitted)
		}
		err := awaitCall(ctx, nil, submitted, nil).err
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, transport.ErrUnknownOutcome) != handedOff {
			t.Fatalf("handoff=%t: unexpected deadline outcome %v", handedOff, err)
		}
		if handedOff && transport.ShouldRetry(err) {
			t.Fatalf("in-flight mutation deadline is retryable: %v", err)
		}
	}
}

func TestLiveConcurrentEndpoints(t *testing.T) {
	addresses := strings.Fields(os.Getenv("OMNISTORE_RDMA_TEST_ENDPOINTS"))
	if len(addresses) == 0 {
		t.Skip("requires multiple live RDMA endpoints")
	}
	if len(addresses) < 2 || addresses[0] == addresses[1] {
		t.Fatal("requires distinct RDMA endpoints")
	}
	client, err := New(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := make(chan struct{})
	results := make(chan error, 2*len(addresses))
	for _, address := range addresses {
		for attempt := 0; attempt < 2; attempt++ {
			go func(address string) {
				<-start
				results <- client.CallProto(ctx, address, "osd.rpc_service_osd", "process_stat",
					&datapb.StatRequest{PoolId: 1, ObjectName: []byte("rdma-lifecycle-probe")}, &datapb.StatReply{})
			}(address)
		}
	}
	close(start)
	for index := 0; index < cap(results); index++ {
		if err := <-results; err != nil {
			t.Errorf("concurrent Native call: %v", err)
		}
	}
}

func TestLiveDialFallsBack(t *testing.T) {
	dead := os.Getenv("OMNISTORE_RDMA_TEST_REJECT_ENDPOINT")
	live := os.Getenv("OMNISTORE_TCP_TEST_ENDPOINT")
	if dead == "" || live == "" {
		t.Skip("requires an unused RDMA endpoint and a live TCP listener")
	}
	endpoint := func(kind transport.Transport, address string) transport.Endpoint {
		host, portText, err := net.SplitHostPort(address)
		if err != nil {
			t.Fatal(err)
		}
		port, err := strconv.ParseUint(portText, 10, 16)
		if err != nil || port == 0 || host == "" {
			t.Fatalf("invalid %s endpoint: %q", kind, address)
		}
		return transport.Endpoint{Transport: kind, Address: host, Port: uint16(port)}
	}
	native, err := New(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const service = "osd.rpc_service_osd"
	const method = "process_stat"
	request := &datapb.StatRequest{PoolId: 1, ObjectName: []byte("rdma-lifecycle-probe")}
	if err := native.CallProto(ctx, dead, service, method, request, &datapb.StatReply{}); !errors.Is(err, transport.ErrConnect) {
		t.Fatalf("expected an RDMA dial error before submission, got %v", err)
	}
	tcp := datatcp.New(time.Second, 3*time.Second, 1)
	defer tcp.Close()
	auto := transport.NewDataRPC(tcp, native)
	if err := auto.CallProto(ctx, []transport.Endpoint{endpoint(transport.RDMA, dead), endpoint(transport.TCP, live)},
		service, method, request, &datapb.StatReply{}); err != nil {
		t.Fatalf("auto did not complete the RPC through the TCP listener: %v", err)
	}
}

func TestLiveDeadlineThenResume(t *testing.T) {
	address := os.Getenv("OMNISTORE_RDMA_TEST_ENDPOINT")
	peerPID := os.Getenv("OMNISTORE_RDMA_TEST_PEER_PID")
	if address == "" || peerPID == "" {
		t.Skip("requires a dedicated RDMA peer controlled by the test runner")
	}
	pid, err := strconv.Atoi(peerPID)
	if err != nil || pid <= 1 || pid == os.Getpid() {
		t.Fatal("requires a dedicated peer process ID")
	}
	peer, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	client, err := New(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	call := func(ctx context.Context) error {
		return client.CallProto(ctx, address, "osd.rpc_service_osd", "process_stat",
			&datapb.StatRequest{PoolId: 1, ObjectName: []byte("rdma-lifecycle-probe")}, &datapb.StatReply{})
	}
	if err := call(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := peer.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	defer peer.Signal(syscall.SIGCONT)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := call(ctx); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, transport.ErrUnknownOutcome) || transport.ShouldRetry(err) {
		t.Fatalf("paused peer call: %v", err)
	}
	if err := peer.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	if err := call(context.Background()); err != nil {
		t.Fatalf("same handle failed after the peer resumed: %v", err)
	}
}

func TestLiveReconnectSameClient(t *testing.T) {
	address := os.Getenv("OMNISTORE_RDMA_TEST_ENDPOINT")
	barriers := os.Getenv("OMNISTORE_RDMA_TEST_BARRIERS")
	if address == "" || barriers == "" {
		t.Skip("requires an isolated RDMA peer and a restart runner")
	}
	client, err := New(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	call := func(ctx context.Context) error {
		return client.CallProto(ctx, address, "osd.rpc_service_osd", "process_stat",
			&datapb.StatRequest{PoolId: 1, ObjectName: []byte("rdma-lifecycle-probe")}, &datapb.StatReply{})
	}
	waitFor := func(name string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			if _, err := os.Stat(filepath.Join(barriers, name)); err == nil {
				return
			} else if !os.IsNotExist(err) || time.Now().After(deadline) {
				t.Fatalf("waiting for %s: %v", name, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	signal := func(name string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(barriers, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := call(ctx); err != nil {
		t.Fatalf("warm RDMA connection: %v", err)
	}
	signal("client-ready")
	waitFor("peer-stopped")
	blocked, stopBlocked := context.WithTimeout(context.Background(), 2*time.Second)
	err = call(blocked)
	stopBlocked()
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, transport.ErrConnect) {
		t.Fatalf("expected a deadline or transport error while the peer was stopped, got %v", err)
	}
	t.Logf("stopped RDMA peer blocked a warm client: %v", err)
	signal("failure-observed")
	waitFor("peer-restarted")
	recovery, stopRecovery := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopRecovery()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		probe, stopProbe := context.WithTimeout(recovery, 2*time.Second)
		err := call(probe)
		stopProbe()
		if err == nil {
			t.Logf("same RDMA client served an RPC again at %s", address)
			signal("client-recovered")
			waitFor("recovery-checked")
			return
		}
		select {
		case <-recovery.Done():
			t.Fatalf("same client did not recover at %s: %v", address, err)
		case <-ticker.C:
		}
	}
}

func TestLiveCloseWhilePeerPaused(t *testing.T) {
	address := os.Getenv("OMNISTORE_RDMA_TEST_ENDPOINT")
	if address == "" {
		t.Skip("requires an isolated RDMA peer controlled by the test runner")
	}
	pid, err := strconv.Atoi(os.Getenv("OMNISTORE_RDMA_TEST_PEER_PID"))
	if err != nil || pid <= 1 || pid == os.Getpid() {
		t.Fatal("requires a dedicated peer process ID")
	}
	peer, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	client, err := New(15 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	call := func(ctx context.Context) error {
		return client.CallProto(ctx, address, "osd.rpc_service_osd", "process_stat",
			&datapb.StatRequest{PoolId: 1, ObjectName: []byte("rdma-lifecycle-probe")}, &datapb.StatReply{})
	}
	if err := call(context.Background()); err != nil {
		t.Fatalf("warm RDMA connection: %v", err)
	}
	if err := peer.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	defer peer.Signal(syscall.SIGCONT)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelled := make(chan error, 1)
	go func() { cancelled <- call(ctx) }()
	pending := make(chan error, 1)
	go func() { pending <- call(context.Background()) }()
	select {
	case err := <-cancelled:
		t.Fatalf("paused peer unexpectedly completed RPC: %v", err)
	case err := <-pending:
		t.Fatalf("paused peer unexpectedly completed RPC: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-cancelled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled call: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("context cancellation did not release the Go caller")
	}
	started := time.Now()
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed >= 5*time.Second {
		t.Fatalf("close waited for the call deadline: %s", elapsed)
	}
	if err := <-pending; !errors.Is(err, ErrUnknown) && !errors.Is(err, ErrNotSent) {
		t.Fatalf("pending call after close: %v", err)
	}
	if err := call(context.Background()); !errors.Is(err, ErrNotSent) {
		t.Fatalf("closed client accepted a new call: %v", err)
	}
}

func TestLivePreparedPayloadCancellation(t *testing.T) {
	address := os.Getenv("OMNISTORE_RDMA_TEST_ENDPOINT")
	peerPID := os.Getenv("OMNISTORE_RDMA_TEST_PEER_PID")
	if address == "" || peerPID == "" {
		t.Skip("requires an isolated RDMA peer controlled by the test runner")
	}
	pid, err := strconv.Atoi(peerPID)
	if err != nil || pid <= 1 || pid == os.Getpid() {
		t.Fatal("requires a dedicated peer process ID")
	}
	peer, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	client, err := New(15 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	backend := client.(*backend)
	const service = "osd.rpc_service_osd"
	probe := func(ctx context.Context) error {
		return client.CallProto(ctx, address, service, "process_stat",
			&datapb.StatRequest{PoolId: 1, ObjectName: []byte("rdma-lifecycle-probe")}, &datapb.StatReply{})
	}
	if err := probe(context.Background()); err != nil {
		t.Fatal(err)
	}
	initial := backend.PayloadPoolUsage()
	prepared, err := backend.AcquirePayload(4*1024*1024, false)
	if err != nil {
		t.Fatalf("could not acquire a Native payload slot: %v", err)
	}
	defer prepared.Close()
	data := prepared.Bytes()
	addressBeforeCancel := &data[0]
	for index := range data {
		data[index] = byte(index)
	}
	if !prepared.Seal(uint32(len(data))) {
		t.Fatal("could not seal the allocated Native slot")
	}
	if err := peer.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	defer peer.Signal(syscall.SIGCONT)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		request := &datapb.NativeChunkRequest{Operation: datapb.NativeChunkRequest_PUT}
		result <- prepared.CallProto(ctx, address, service, "process_native_chunk", request, &datapb.NativeChunkReply{})
	}()
	select {
	case err := <-result:
		t.Fatalf("paused peer completed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("prepared call cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("prepared call blocked on cancellation")
	}
	prepared.Close()
	held := make([]transport.WritablePayload, 6)
	for index := range held {
		slot, err := backend.AcquirePayload(1, false)
		if err != nil {
			t.Fatalf("free slot %d unavailable: %v", index, err)
		}
		held[index] = slot
		slot.Bytes()[0] = byte(index + 1)
		defer slot.Close()
	}
	if slot := backend.PreparePayload([]byte{0}); slot != nil {
		slot.Close()
		t.Fatal("in-flight write slot recycled before completion")
	}
	if err := peer.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	recovery, stopRecovery := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopRecovery()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var recycled transport.WritablePayload
	for {
		slot, err := backend.AcquirePayload(1, false)
		if err == nil {
			recycled = slot
			break
		}
		if !errors.Is(err, ErrUnavailable) {
			t.Fatal(err)
		}
		select {
		case <-recovery.Done():
			t.Fatalf("canceled in-flight slot never returned: %+v", backend.PayloadPoolUsage())
		case <-ticker.C:
		}
	}
	defer recycled.Close()
	if &recycled.Bytes()[0] != addressBeforeCancel {
		t.Fatal("the canceled request's slot was not reused")
	}
	recycled.Bytes()[0] = 0x7f
	prepared.Close()
	if extra, err := backend.AcquirePayload(1, false); !errors.Is(err, ErrUnavailable) || extra != nil {
		if extra != nil {
			extra.Close()
		}
		t.Fatalf("closing the old lease released a live slot: %v", err)
	}
	if err := probe(recovery); err != nil {
		t.Fatalf("same client did not resume RDMA RPCs: %v", err)
	}
	if recycled.Bytes()[0] != 0x7f {
		t.Fatal("late completion modified the recycled slot")
	}
	for index, slot := range held {
		if slot.Bytes()[0] != byte(index+1) {
			t.Fatalf("slot %d changed while retained", index)
		}
		slot.Close()
	}
	recycled.Close()
	if usage := backend.PayloadPoolUsage(); usage.Capacity != initial.Capacity || usage.Free != initial.Free ||
		usage.Reads != initial.Reads || usage.Writes != initial.Writes || usage.WriteFailures <= initial.WriteFailures {
		t.Fatalf("slot accounting did not recover: initial=%+v final=%+v", initial, usage)
	}
	t.Log("native write slots exhausted while canceled work was pending, then the original DMA slot was reused without affecting live leases")
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}
