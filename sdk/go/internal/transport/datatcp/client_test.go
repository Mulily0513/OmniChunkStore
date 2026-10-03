package datatcp

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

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

	client := New(time.Second, time.Second)
	defer client.Close()
	seenStages := make(map[string]bool)
	client.SetStageObserver(func(stage string, _ time.Duration, _ error) {
		seenStages[stage] = true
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
		"response_read", "response_unmarshal",
	} {
		if !seenStages[stage] {
			t.Errorf("transport stage %q was not observed", stage)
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

	client := New(time.Second, time.Second)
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
		time.Sleep(100 * time.Millisecond)
		_ = writeProtoFrameForTest(conn, seq, &datapb.ReadReply{Data: []byte("late")})
	}()

	outerCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := time.Now()
	err = New(time.Second, 20*time.Millisecond).CallProto(
		outerCtx, listener.Addr().String(), "osd.rpc_service_osd", "process_read",
		&datapb.ReadRequest{PoolId: 1, PgId: 2, ObjectName: []byte("chunk-1"), Length: 4},
		&datapb.ReadReply{})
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

func writeProtoFrameForTest(conn net.Conn, seq uint64, message gogoproto.Message) error {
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
