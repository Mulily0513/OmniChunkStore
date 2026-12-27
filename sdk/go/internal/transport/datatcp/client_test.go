package datatcp

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
)

func TestResponseHeaderEOFDiscardsOtherIdleConnections(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client := New(time.Second, time.Second, 2)
	defer client.Close()
	address := listener.Addr().String()
	pool, err := client.protoPool(address)
	if err != nil {
		t.Fatal(err)
	}
	acquire := func() (net.Conn, net.Conn) {
		t.Helper()
		lease, err := pool.acquire(ctx, net.Dialer{}, address)
		if err != nil {
			t.Fatal(err)
		}
		peer, err := listener.Accept()
		if err != nil {
			pool.release(lease.conn, false)
			t.Fatal(err)
		}
		return lease.conn, peer
	}
	older, olderPeer := acquire()
	defer olderPeer.Close()
	newer, newerPeer := acquire()
	defer newerPeer.Close()
	pool.release(older, true)
	pool.release(newer, true)
	serverDone := make(chan error, 1)
	go func() {
		_, _, _, _, err := readProtoFrameForTest(newerPeer)
		_ = newerPeer.Close()
		if err != nil {
			serverDone <- err
			return
		}
		fresh, err := listener.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer fresh.Close()
		seq, _, _, _, err := readProtoFrameForTest(fresh)
		if err == nil {
			err = writeProtoFrameForTest(fresh, seq, &datapb.ReadReply{Data: []byte("fresh")})
		}
		serverDone <- err
	}()
	call := func(reply *datapb.ReadReply) error {
		return client.CallProto(ctx, address, "osd.rpc_service_osd", "process_read", &datapb.ReadRequest{}, reply)
	}
	if err := call(&datapb.ReadReply{}); !errors.Is(err, transport.ErrUnknownOutcome) || !errors.Is(err, io.EOF) {
		t.Fatalf("first failure must still be ambiguous: %v", err)
	}
	reply := &datapb.ReadReply{}
	if err := call(reply); err != nil || string(reply.Data) != "fresh" {
		t.Fatalf("next independent call did not dial afresh: %q, %v", reply.Data, err)
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
}

func TestConfiguredPoolIsBoundedAndCancelable(t *testing.T) {
	for _, size := range []int{0, 1, 4, 16, 64} {
		client := New(time.Second, time.Second, size)
		pool, err := client.protoPool("127.0.0.1:1")
		if err != nil {
			t.Fatal(err)
		}
		want := size
		if want == 0 {
			want = protoConnectionPoolSize
		}
		if cap(pool.tokens) != want {
			t.Fatalf("size=%d capacity=%d want=%d", size, cap(pool.tokens), want)
		}
		for i := 0; i < want; i++ {
			pool.tokens <- struct{}{}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		got, err := pool.acquire(ctx, net.Dialer{}, "127.0.0.1:1")
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || got.conn != nil || len(pool.tokens) != want {
			t.Fatalf("bounded wait: size=%d err=%v tokens=%d conn=%v", size, err, len(pool.tokens), got.conn)
		}
		client.Close()
	}
}

func TestCallProtoWaitersDoNotMarshal(t *testing.T) {
	client := New(time.Second, time.Second, 1)
	defer client.Close()
	address := "127.0.0.1:1"
	pool, err := client.protoPool(address)
	if err != nil {
		t.Fatal(err)
	}
	pool.tokens <- struct{}{}
	defer func() { <-pool.tokens }()
	marshaled := false
	client.SetStageObserver(func(_, stage string, _ uint64, _ time.Duration, _ error) {
		if stage == "request_marshal" {
			marshaled = true
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = client.CallProto(ctx, address, "osd.rpc_service_osd", "process_write",
		&datapb.WriteRequest{Data: make([]byte, 4<<20)}, &datapb.WriteReply{})
	if !errors.Is(err, context.DeadlineExceeded) || marshaled || len(client.wireBuffers) != 0 {
		t.Fatalf("waiter marshaled before admission: err=%v marshaled=%v idle=%d", err, marshaled, len(client.wireBuffers))
	}
}

func TestCallProtoScratchDoesNotAliasResponse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		for i := 0; i < 3; i++ {
			seq, _, _, _, err := readProtoFrameForTest(conn)
			if err != nil {
				serverErr <- err
				return
			}
			if err = writeProtoFrameForTest(conn, seq, &datapb.ReadReply{Data: bytes.Repeat([]byte{byte(i + 1)}, 1<<20)}); err != nil {
				serverErr <- err
				return
			}
		}
		serverErr <- nil
	}()
	client := New(time.Second, time.Second, 0)
	defer client.Close()
	var retained [][]byte
	for i := 0; i < 3; i++ {
		response := &datapb.ReadReply{}
		if err := client.CallProto(context.Background(), listener.Addr().String(), "osd.rpc_service_osd", "process_read",
			&datapb.ReadRequest{PoolId: 1, ObjectName: []byte("chunk"), Length: 1 << 20}, response); err != nil {
			t.Fatal(err)
		}
		retained = append(retained, response.Data)
	}
	for i, data := range retained {
		if !bytes.Equal(data, bytes.Repeat([]byte{byte(i + 1)}, 1<<20)) {
			t.Fatalf("response %d changed after scratch reuse", i)
		}
	}
	if len(client.wireBuffers) != 1 || cap(client.wireBuffers) != protoConnectionPoolSize {
		t.Fatalf("scratch retention is not bounded: len=%d cap=%d", len(client.wireBuffers), cap(client.wireBuffers))
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestCallProtoRoundTripWithChunkServerFrame(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serverErr := make(chan error, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverErr <- acceptErr
			return
		}
		defer conn.Close()
		seq, service, method, body, readErr := readProtoFrameForTest(conn)
		if readErr != nil {
			serverErr <- readErr
			return
		}
		if service != "osd.rpc_service_osd" || method != "process_read" {
			serverErr <- testingError("unexpected protobuf RPC request")
			return
		}
		var request datapb.ReadRequest
		if err := gogoproto.Unmarshal(body, &request); err != nil {
			serverErr <- err
			return
		}
		serverErr <- writeProtoFrameForTest(conn, seq, &datapb.ReadReply{
			Data: []byte("reply"),
		})
	}()

	client := New(time.Second, time.Second, 0)
	defer client.Close()
	seenStages := make(map[string]bool)
	client.SetStageObserver(func(operation, stage string, size uint64, _ time.Duration, _ error) {
		if operation != "read" {
			t.Errorf("observed operation %q, want read", operation)
		}
		seenStages[stage] = true
		if size != 5 {
			t.Errorf("observed size %d, want 5", size)
		}
	})
	response := &datapb.ReadReply{}
	err = client.CallProto(
		context.Background(), listener.Addr().String(), "osd.rpc_service_osd", "process_read",
		&datapb.ReadRequest{PoolId: 1, PgId: 2, ObjectName: []byte("chunk-1"), Length: 5}, response)
	if err != nil {
		t.Fatal(err)
	}
	if string(response.GetData()) != "reply" {
		t.Fatalf("response data = %q, want reply", response.GetData())
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{
		"request_marshal", "pool_wait", "connect", "request_write",
		"response_read", "response_header_read", "response_body_read", "response_unmarshal",
	} {
		if !seenStages[stage] {
			t.Errorf("transport stage %q was not observed", stage)
		}
	}
}

func TestNativeWireBytesIncludePartialResponse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverDone := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer conn.Close()
		seq, _, _, _, err := readProtoFrameForTest(conn)
		if err != nil {
			serverDone <- err
			return
		}
		var frame bytes.Buffer
		err = writeProtoFrameForTest(&frame, seq, &datapb.NativeChunkReply{Data: []byte("reply")})
		if err == nil {
			_, err = conn.Write(frame.Bytes()[:protobufRPCHeaderSize+2])
		}
		serverDone <- err
	}()
	client := New(time.Second, time.Second, 1)
	defer client.Close()
	const service, method = "osd.rpc_service_osd", "process_native_chunk"
	request := &datapb.NativeChunkRequest{Operation: datapb.NativeChunkRequest_READ, Length: 4096}
	wantSent := int64(protobufRPCHeaderSize + len(service) + len(method) + gogoproto.Size(request))
	observed := 0
	client.SetWireObserver(func(operation string, sent, received int64) {
		observed++
		if operation != "native_read" || sent != wantSent || received != protobufRPCHeaderSize+2 {
			t.Errorf("wire observation: operation=%s sent=%d (want %d) received=%d", operation, sent, wantSent, received)
		}
	})
	err = client.CallProto(context.Background(), listener.Addr().String(), service, method, request, &datapb.NativeChunkReply{})
	if !errors.Is(err, transport.ErrUnknownOutcome) || !errors.Is(err, io.ErrUnexpectedEOF) || observed != 1 {
		t.Fatalf("partial response must produce one observation and an ambiguous error: observed=%d err=%v", observed, err)
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
}

func TestRPCMetricOperationIsBounded(t *testing.T) {
	for method, want := range map[string]string{
		"process_read": "read", "process_write": "write",
		"process_stat": "stat", "process_list": "list", "process_delete": "delete",
		"client-specific-chunk-100": "other", "client-specific-chunk-200": "other", "": "other",
	} {
		if got := rpcOperation(method); got != want {
			t.Errorf("rpcOperation(%q) = %q, want %q", method, got, want)
		}
	}
}

func TestRPCObjectBytesUsePayloadNotWireSize(t *testing.T) {
	for _, tc := range []struct {
		method  string
		request gogoproto.Message
		want    uint64
	}{
		{"process_read", &datapb.ReadRequest{ObjectName: []byte("long-name"), Length: 4 * 1024 * 1024}, 4 * 1024 * 1024},
		{"process_write", &datapb.WriteRequest{Data: make([]byte, 128*1024)}, 128 * 1024},
		{"process_write", &datapb.WriteRequest{Data: []byte("value")}, 5},
		{"process_read", &datapb.WriteRequest{Data: []byte("wrong-type")}, 0},
		{"unbounded-client-method", &datapb.ReadRequest{Length: 123}, 0},
		{"process_read", &datapb.ReadRequest{}, 0},
	} {
		if got := rpcObjectBytes(tc.method, tc.request); got != tc.want {
			t.Errorf("%s: bytes=%d, want %d", tc.method, got, tc.want)
		}
	}
}

func TestCallProtoReusesConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serverErr := make(chan error, 1)
	accepted := make(chan struct{}, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverErr <- acceptErr
			return
		}
		accepted <- struct{}{}
		defer conn.Close()
		for i := 0; i < 2; i++ {
			seq, service, method, _, readErr := readProtoFrameForTest(conn)
			if readErr != nil {
				serverErr <- readErr
				return
			}
			if service != "osd.rpc_service_osd" || method != "process_read" {
				serverErr <- testingError("unexpected protobuf RPC request")
				return
			}
			if err := writeProtoFrameForTest(conn, seq, &datapb.ReadReply{Data: []byte("reply")}); err != nil {
				serverErr <- err
				return
			}
		}
		serverErr <- nil
	}()

	client := New(time.Second, time.Second, 0)
	defer client.Close()
	for i := 0; i < 2; i++ {
		response := &datapb.ReadReply{}
		if err := client.CallProto(
			context.Background(), listener.Addr().String(), "osd.rpc_service_osd", "process_read",
			&datapb.ReadRequest{PoolId: 1, PgId: 2, ObjectName: []byte("chunk-1"), Length: 5}, response); err != nil {
			t.Fatal(err)
		}
		if string(response.GetData()) != "reply" {
			t.Fatalf("response data = %q, want reply", response.GetData())
		}
	}

	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("fake ChunkServer did not accept a connection")
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestCallProtoHonorsRequestTimeoutBeforeOuterDeadline(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serverDone := make(chan struct{})
	requestReceived := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		seq, _, _, _, readErr := readProtoFrameForTest(conn)
		if readErr != nil {
			return
		}
		close(requestReceived)
		time.Sleep(100 * time.Millisecond)
		_ = writeProtoFrameForTest(conn, seq, &datapb.ReadReply{Data: []byte("late")})
	}()

	outerCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := time.Now()
	client := New(time.Second, 20*time.Millisecond, 0)
	defer client.Close()
	attempts := 0
	err = transport.Do(outerCtx, 3, func(ctx context.Context) error {
		attempts++
		return client.CallProto(ctx, listener.Addr().String(), "osd.rpc_service_osd", "process_read",
			&datapb.ReadRequest{PoolId: 1, PgId: 2, ObjectName: []byte("chunk-1"), Length: 4},
			&datapb.ReadReply{})
	})
	if err == nil {
		t.Fatal("CallProto succeeded, want request timeout")
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("CallProto error = %T %v, want a timeout", err, err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("CallProto took %s, request timeout was ignored", elapsed)
	}
	<-serverDone
	select {
	case <-requestReceived:
	default:
		t.Fatal("server did not receive the complete request")
	}
	if !errors.Is(err, transport.ErrUnknownOutcome) || attempts != 1 {
		t.Fatalf("result = %v after %d attempts, want an unknown outcome without replay", err, attempts)
	}
}

func readProtoFrameForTest(conn net.Conn) (uint64, string, string, []byte, error) {
	header := make([]byte, protobufRPCHeaderSize)
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, "", "", nil, err
	}
	if binary.BigEndian.Uint32(header[0:4]) != protobufRPCMagic ||
		binary.BigEndian.Uint16(header[4:6]) != protobufRPCVersion ||
		binary.BigEndian.Uint16(header[6:8]) != 0 {
		return 0, "", "", nil, testingError("invalid protobuf RPC request frame")
	}
	seq := binary.BigEndian.Uint64(header[8:16])
	service := make([]byte, binary.BigEndian.Uint32(header[16:20]))
	method := make([]byte, binary.BigEndian.Uint32(header[20:24]))
	body := make([]byte, binary.BigEndian.Uint32(header[24:28]))
	if _, err := io.ReadFull(conn, service); err != nil {
		return 0, "", "", nil, err
	}
	if _, err := io.ReadFull(conn, method); err != nil {
		return 0, "", "", nil, err
	}
	if _, err := io.ReadFull(conn, body); err != nil {
		return 0, "", "", nil, err
	}
	return seq, string(service), string(method), body, nil
}

func writeProtoFrameForTest(conn io.Writer, seq uint64, message gogoproto.Message) error {
	body, err := gogoproto.Marshal(message)
	if err != nil {
		return err
	}
	header := make([]byte, protobufRPCHeaderSize)
	binary.BigEndian.PutUint32(header[0:4], protobufRPCMagic)
	binary.BigEndian.PutUint16(header[4:6], protobufRPCVersion)
	binary.BigEndian.PutUint16(header[6:8], protobufRPCResponse)
	binary.BigEndian.PutUint64(header[8:16], seq)
	binary.BigEndian.PutUint32(header[24:28], uint32(len(body)))
	if _, err := conn.Write(header); err != nil {
		return err
	}
	_, err = conn.Write(body)
	return err
}

type testingError string

func (e testingError) Error() string { return string(e) }
