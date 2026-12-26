package omnistore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	"google.golang.org/grpc"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
	transportretry "omnistorage/sdk/go/internal/transport"
)

func TestMaxChunkSize(t *testing.T) {
	if MaxChunkSize != 4*1024*1024 {
		t.Fatalf("MaxChunkSize = %d, want %d", MaxChunkSize, 4*1024*1024)
	}
}

func TestReadReplyIntoNativeCodec(t *testing.T) {
	for _, size := range []int{0, 1, 127, 128, 4096, 128 << 10, 4 << 20} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			guard := bytes.Repeat([]byte{0xcc}, size+32)
			destination := guard[:size:size]
			response := &readReplyInto{destination: destination}
			payload := bytes.Repeat([]byte{0x53}, size)
			wire, err := gogoproto.Marshal(&datapb.ReadReply{Data: payload})
			if err != nil {
				t.Fatal(err)
			}
			// Unknown field 99 must survive native decoding/encoding too.
			wire = append(wire, 0x98, 0x06, 0x01)
			if err := gogoproto.Unmarshal(wire, response); err != nil {
				t.Fatal(err)
			}
			if response.GetState() != 0 || !bytes.Equal(response.Data, payload) {
				t.Fatalf("decoded response differs: state=%d length=%d", response.GetState(), len(response.Data))
			}
			if size > 0 && &response.Data[0] != &destination[0] {
				t.Fatal("native decoder did not reuse the caller-owned destination")
			}
			encoded, err := gogoproto.Marshal(&response.ReadReply)
			if err != nil || !bytes.Equal(encoded, wire) {
				t.Fatalf("native wire/unknown-field round trip: %v", err)
			}
			for i := range wire {
				wire[i] = 0
			}
			if !bytes.Equal(response.Data, payload) {
				t.Fatal("response aliases pooled wire bytes")
			}
			if !bytes.Equal(guard[size:], bytes.Repeat([]byte{0xcc}, 32)) {
				t.Fatal("decoder overwrote destination guard")
			}
			// An error or a short next reply cannot retain a prior state's data.
			failed, _ := gogoproto.Marshal(&datapb.ReadReply{State: -84})
			if err := gogoproto.Unmarshal(failed, response); err != nil || response.State != -84 || len(response.Data) != 0 {
				t.Fatalf("error response retained previous data: %v", err)
			}
			if err := gogoproto.Unmarshal([]byte{0x12, 0x02, 0x01}, response); err == nil {
				t.Fatal("truncated bytes accepted")
			}
			if err := gogoproto.Unmarshal(nil, response); err != nil || response.State != 0 || len(response.Data) != 0 {
				t.Fatalf("retry did not reset response: %v", err)
			}
		})
	}
}

func BenchmarkReadReplyDecode(b *testing.B) {
	payload := bytes.Repeat([]byte{0x53}, 4<<20)
	wire, _ := gogoproto.Marshal(&datapb.ReadReply{Data: payload})
	for _, into := range []bool{false, true} {
		b.Run(fmt.Sprintf("caller-buffer=%t", into), func(b *testing.B) {
			var response gogoproto.Message = &datapb.ReadReply{}
			if into {
				response = &readReplyInto{destination: make([]byte, len(payload))}
			}
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := gogoproto.Unmarshal(wire, response); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestReadReplyIntoCanGrowWithoutTruncating(t *testing.T) {
	buffer := make([]byte, 128, 128)
	response := &readReplyInto{destination: buffer}
	payload := bytes.Repeat([]byte{0xa7}, 4096)
	wire, err := gogoproto.Marshal(&datapb.ReadReply{Data: payload})
	if err != nil {
		t.Fatal(err)
	}
	if err := gogoproto.Unmarshal(wire, response); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(response.Data, payload) {
		t.Fatal("response larger than the size hint was truncated")
	}
	if &response.Data[0] == &buffer[0] {
		t.Fatal("oversized response must allocate independently")
	}
	for i := range wire {
		wire[i] = 0
	}
	if !bytes.Equal(response.Data, payload) {
		t.Fatal("grown response borrowed wire memory")
	}
}

func TestConnectionLimitValidation(t *testing.T) {
	for _, limit := range []int{-1, 65, 1000} {
		client, err := New(Config{Monitors: []string{"127.0.0.1:3333"}, ConnectionsPerOSD: limit})
		if !errors.Is(err, ErrInvalidArgument) || client != nil {
			t.Fatalf("invalid connection limit %d accepted: %v %v", limit, client, err)
		}
	}
}

func TestBusyRemainsRetryable(t *testing.T) {
	for _, state := range []int32{-16, -11} {
		if err := dataStateError("put", state); !transportretry.ShouldRetry(err) {
			t.Fatalf("busy state %d must retry: %v", state, err)
		}
	}
}

func TestDataStateErrorPreservesRetryableLeaderStatus(t *testing.T) {
	err := dataStateError("stat", -135)
	if !transportretry.ShouldRetry(err) {
		t.Fatalf("dataStateError() = %v, want a retryable wire status", err)
	}
	if !errors.Is(mapWireError(err), ErrNotLeader) {
		t.Fatalf("mapWireError(%v) does not preserve ErrNotLeader", err)
	}
}

func TestMissingPGRefreshesPlacementWithoutTreatingObjectAsMissing(t *testing.T) {
	for _, operation := range []string{"read", "stat", "write", "delete"} {
		missingPG := dataStateError(operation, -144)
		if !transportretry.ShouldRetry(missingPG) || errors.Is(mapWireError(missingPG), ErrNotFound) {
			t.Fatalf("%s: missing PG must refresh placement, got %v", operation, missingPG)
		}
		missingObject := dataStateError(operation, -2)
		if transportretry.ShouldRetry(missingObject) || !errors.Is(mapWireError(missingObject), ErrNotFound) {
			t.Fatalf("%s: missing object must remain NotFound, got %v", operation, missingObject)
		}
	}
}

func TestRetryRefreshesMissingAndStaleMonitorLeader(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	server := grpc.NewServer()
	defer server.Stop()
	fixture := &fakeMonitorServer{osdPort: 9000, missingFirst: true}
	monitorpb.RegisterMonitorServiceServer(server, fixture)
	go server.Serve(listener)
	api, err := New(Config{Monitors: []string{listener.Addr().String()}, MaxRetries: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var calls int
	var responseBytes uint64
	err = api.(*client).execute(ctx, ChunkRef{PoolID: 1, ChunkID: "chunk"}, "read", 1, &responseBytes,
		func(_ context.Context, target routing.Target) error {
			if target.OSDID != 1 {
				t.Fatalf("called OSD %d, want the Monitor-observed leader", target.OSDID)
			}
			calls++
			if calls == 1 {
				return dataStateError("read", -135)
			}
			return nil
		})
	if err != nil || calls != 2 || fixture.calls.Load() != 3 {
		t.Fatalf("read made %d data calls and %d map calls, error %v; want two data calls, three map calls and success", calls, fixture.calls.Load(), err)
	}
}

func TestClientWriteReadDeleteThroughMonitorAndOSD(t *testing.T) {
	monitor, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close()
	monitorServer := grpc.NewServer()
	fakeMonitor := &fakeMonitorServer{}
	monitorpb.RegisterMonitorServiceServer(monitorServer, fakeMonitor)
	osd, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer osd.Close()
	fakeMonitor.osdPort = uint32(osd.Addr().(*net.TCPAddr).Port)

	var storageMu sync.Mutex
	storage := make([]byte, 64)
	serverErr := make(chan error, 15)
	var servers sync.WaitGroup
	servers.Add(2)
	go serveFakeMonitor(monitorServer, monitor, &servers)
	go serveFakeOSD(osd, &storageMu, &storage, 10, serverErr, &servers)

	client, err := New(Config{
		Monitors:       []string{monitor.Addr().String()},
		DialTimeout:    time.Second,
		RequestTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ref := ChunkRef{PoolID: 1, ChunkID: "chunk-1"}
	written := []byte("hello omnistore")
	n, err := client.WriteAt(context.Background(), ref, 4, written)
	if err != nil || n != len(written) {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	readBuffer := make([]byte, len(written))
	n, err = client.ReadAt(context.Background(), ref, 4, readBuffer)
	if err != nil || n != len(written) || !bytes.Equal(readBuffer, written) {
		t.Fatalf("ReadAt = %d, %v, data=%q", n, err, readBuffer)
	}
	owned, err := client.ReadChunk(context.Background(), ref, 4, uint32(len(written)))
	if err != nil || !bytes.Equal(owned, written) {
		t.Fatalf("ReadChunk = %q, %v", owned, err)
	}
	for _, hint := range []int{1, len(written)} {
		buffer := make([]byte, 0, hint)
		data, err := client.ReadChunkInto(context.Background(), ref, 4, uint32(len(written)), buffer)
		if err != nil || !bytes.Equal(data, written) {
			t.Fatalf("ReadChunkInto(hint=%d) = %q, %v", hint, data, err)
		}
		if hint == len(written) && &data[0] != &buffer[:cap(buffer)][0] {
			t.Fatal("ReadChunkInto did not reuse sufficient caller capacity")
		}
	}
	if _, err := client.ReadChunk(context.Background(), ref, MaxChunkSize, 1); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("ReadChunk range error = %v", err)
	}
	if empty, err := client.ReadChunk(context.Background(), ref, 0, 0); err != nil || len(empty) != 0 {
		t.Fatalf("empty ReadChunk = %q, %v", empty, err)
	}
	info, err := client.Stat(context.Background(), ref)
	if err != nil || info.Size != uint32(4+len(written)) {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	if err := client.Delete(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(owned, written) {
		t.Fatal("returned ReadChunk data was overwritten by a later RPC")
	}
	if _, err := client.Stat(context.Background(), ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Stat after Delete error = %v, want ErrNotFound", err)
	}

	monitorServer.Stop()
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	osd.Close()
	servers.Wait()
	close(serverErr)
	for serverErr := range serverErr {
		if serverErr != nil {
			t.Fatal(serverErr)
		}
	}
}

func TestClientListAgainstCluster(t *testing.T) {
	monitorValue := os.Getenv("OMNISTORE_LIST_MONITORS")
	if monitorValue == "" {
		t.Skip("set OMNISTORE_LIST_MONITORS to run against a live OmniStore cluster")
	}
	monitors := strings.Split(monitorValue, ",")
	poolID := uint64(1)
	client, err := New(Config{
		Monitors:       monitors,
		PoolID:         poolID,
		DialTimeout:    2 * time.Second,
		RequestTimeout: 5 * time.Second,
		MaxRetries:     5,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	prefix := fmt.Sprintf("sdk-list-%d/", time.Now().UnixNano())
	expected := map[string][]byte{
		prefix + "a": []byte("alpha"),
		prefix + "b": []byte("bravo-bravo"),
		prefix + "c": []byte("charlie-charlie-charlie"),
	}
	for key, data := range expected {
		ref := ChunkRef{PoolID: poolID, ChunkID: key}
		if _, err := client.WriteAt(ctx, ref, 0, data); err != nil {
			t.Fatalf("write %q: %v", key, err)
		}
		defer client.Delete(context.Background(), ref)
	}

	var got []ChunkEntry
	marker := ""
	for {
		page, hasMore, next, err := client.ListChunks(ctx, poolID, prefix, marker, 2)
		if err != nil {
			t.Fatalf("list marker %q: %v", marker, err)
		}
		got = append(got, page...)
		if !hasMore {
			break
		}
		if next == "" || next == marker {
			t.Fatalf("list marker did not advance: previous=%q next=%q", marker, next)
		}
		marker = next
	}
	sort.Slice(got, func(i, j int) bool { return got[i].ChunkID < got[j].ChunkID })
	wantKeys := make([]string, 0, len(expected))
	for key := range expected {
		wantKeys = append(wantKeys, key)
	}
	sort.Strings(wantKeys)
	if len(got) != len(wantKeys) {
		t.Fatalf("list count: got %d, want %d", len(got), len(wantKeys))
	}
	for i, key := range wantKeys {
		if got[i].ChunkID != key || got[i].Size != uint32(len(expected[key])) {
			t.Fatalf("list entry %d: got %+v, want key=%q size=%d", i, got[i], key, len(expected[key]))
		}
	}
}

type leaderTestBackend struct {
	call func(address, method string, response gogoproto.Message) error
}

func (backend leaderTestBackend) CallProto(_ context.Context, address, _, method string, _, response gogoproto.Message) error {
	return backend.call(address, method, response)
}

func (leaderTestBackend) Close() error { return nil }

func TestMutableWriteLeaderRecovery(t *testing.T) {
	for _, test := range []struct {
		name      string
		admitted  bool
		hint      *datapb.LeaderHint
		wantProbe int
	}{
		{name: "hint", hint: &datapb.LeaderHint{OsdId: 2, Term: 4}},
		{name: "old-term", hint: &datapb.LeaderHint{OsdId: 2, Term: 2}, wantProbe: 1},
		{name: "not-a-member", hint: &datapb.LeaderHint{OsdId: 3, Term: 4}, wantProbe: 1},
		{name: "same-target", hint: &datapb.LeaderHint{OsdId: 1, Term: 3}, wantProbe: 1},
		{name: "possibly-admitted", admitted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			fixture := &fakeMonitorServer{osdPort: 9001, replicaPort: 9002}
			monitorpb.RegisterMonitorServiceServer(server, fixture)
			go server.Serve(listener)
			t.Cleanup(server.Stop)
			api, err := New(Config{Monitors: []string{listener.Addr().String()}, MaxRetries: 2})
			if err != nil {
				t.Fatal(err)
			}
			defer api.Close()
			client := api.(*client)
			var oldWrites, newWrites, probes int
			client.transport = transportretry.NewDataRPC(leaderTestBackend{call: func(address, method string, response gogoproto.Message) error {
				switch {
				case address == "127.0.0.1:9001" && method == "process_write":
					oldWrites++
					*response.(*datapb.WriteReply) = datapb.WriteReply{State: -135, NotAdmitted: !test.admitted, Leader: test.hint}
				case address == "127.0.0.1:9002" && method == "process_write":
					newWrites++
				case address == "127.0.0.1:9002" && method == "lookup_leader":
					probes++
					response.(*datapb.LookupLeaderReply).Leader = &datapb.LeaderHint{OsdId: 2, Term: 4}
				default:
					t.Fatalf("unexpected %s to %s", method, address)
				}
				return nil
			}}, nil)
			client.routing, err = routing.New([]string{listener.Addr().String()}, client.transport)
			if err != nil {
				t.Fatal(err)
			}
			ident := ChunkRef{PoolID: 1, ChunkID: "chunk"}
			if _, err = client.WriteAt(context.Background(), ident, 0, []byte("first")); test.admitted {
				if !errors.Is(err, ErrUnknownOutcome) || newWrites != 0 {
					t.Fatalf("ambiguous write replayed or misclassified: %d, %v", newWrites, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if _, err = client.WriteAt(context.Background(), ident, 0, []byte("second")); err != nil || newWrites != 2 {
					t.Fatalf("recovered route was not cached: %d, %v", newWrites, err)
				}
			}
			if oldWrites != 1 || probes != test.wantProbe || fixture.calls.Load() != 1 {
				t.Fatalf("old writes=%d, probes=%d, Monitor calls=%d", oldWrites, probes, fixture.calls.Load())
			}
		})
	}
}

type fakeMonitorServer struct {
	monitorpb.UnimplementedMonitorServiceServer
	osdPort      uint32
	replicaPort  uint32
	thirdPort    uint32
	missingFirst bool
	calls        atomic.Int32
}

func (s *fakeMonitorServer) Handle(context.Context, *monitorpb.Request) (*monitorpb.Response, error) {
	pg := &monitorpb.PGInfo{Osdid: []int32{1}}
	osds := []*monitorpb.OsdDynamicInfo{{
		Osdid: 1, Address: "127.0.0.1", Isin: true, Isup: true,
		ShardedPorts: map[uint32]*monitorpb.ShardCore{0: {Port: s.osdPort}},
	}}
	if s.replicaPort != 0 {
		pg.Osdid = append(pg.Osdid, 2)
		osds = append(osds, &monitorpb.OsdDynamicInfo{
			Osdid: 2, Address: "127.0.0.1", Isin: true, Isup: true,
			ShardedPorts: map[uint32]*monitorpb.ShardCore{0: {Port: s.replicaPort}},
		})
	}
	if s.thirdPort != 0 {
		pg.Mode = monitorpb.PoolMode_IMMUTABLE
		pg.Osdid = append(pg.Osdid, 3)
		osds = append(osds, &monitorpb.OsdDynamicInfo{
			Osdid: 3, Address: "127.0.0.1", Isin: true, Isup: true,
			ShardedPorts: map[uint32]*monitorpb.ShardCore{0: {Port: s.thirdPort}},
		})
	}
	if call := s.calls.Add(1); !s.missingFirst || call > 1 {
		pg.ObservedLeaderId = 1
		pg.ObservedLeaderTerm = 3
	}
	return &monitorpb.Response{Union: &monitorpb.Response_GetClusterMapResponse{
		GetClusterMapResponse: &monitorpb.GetClusterMapResponse{
			GomResponse: &monitorpb.GetOsdMapResponse{
				Errorcode: monitorpb.OsdMapErrorCode_ok,
				Osds:      osds,
			},
			GpmResponse: &monitorpb.GetPgMapResponse{
				Errorcode: map[int32]monitorpb.GetPgMapErrorCode{1: monitorpb.GetPgMapErrorCode_pgMapGetOk},
				Pgs:       map[int32]*monitorpb.PGInfos{1: {Pi: []*monitorpb.PGInfo{pg}}},
			},
		},
	}}, nil
}

func serveFakeMonitor(server *grpc.Server, listener net.Listener, done *sync.WaitGroup) {
	defer done.Done()
	_ = server.Serve(listener)
}

func serveFakeOSD(listener net.Listener, storageMu *sync.Mutex, storage *[]byte, count int, errs chan<- error, done *sync.WaitGroup) {
	defer done.Done()
	defer listener.Close()
	exists := false
	logicalSize := uint32(0)
	for i := 0; i < count; i++ {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			errs <- err
			return
		}
		func() {
			defer conn.Close()
			for requestIndex := 0; requestIndex < count; requestIndex++ {
				seq, method, body, err := readProtoTestRequest(conn)
				if err != nil {
					if errors.Is(err, io.EOF) {
						return
					}
					errs <- err
					return
				}
				var response gogoproto.Message
				switch method {
				case "process_write":
					var request datapb.WriteRequest
					if err := gogoproto.Unmarshal(body, &request); err != nil {
						errs <- err
						return
					}
					storageMu.Lock()
					copy((*storage)[request.Offset:], request.Data)
					exists = true
					end := request.Offset + uint64(len(request.Data))
					if end > uint64(logicalSize) {
						logicalSize = uint32(end)
					}
					storageMu.Unlock()
					response = &datapb.WriteReply{}
				case "process_read":
					var request datapb.ReadRequest
					if err := gogoproto.Unmarshal(body, &request); err != nil {
						errs <- err
						return
					}
					storageMu.Lock()
					data := append([]byte(nil), (*storage)[request.Offset:request.Offset+request.Length]...)
					storageMu.Unlock()
					response = &datapb.ReadReply{Data: data}
				case "process_delete":
					var request datapb.DeleteRequest
					if err := gogoproto.Unmarshal(body, &request); err != nil {
						errs <- err
						return
					}
					storageMu.Lock()
					*storage = make([]byte, len(*storage))
					exists = false
					logicalSize = 0
					storageMu.Unlock()
					response = &datapb.DeleteReply{}
				case "process_stat":
					var request datapb.StatRequest
					if err := gogoproto.Unmarshal(body, &request); err != nil {
						errs <- err
						return
					}
					storageMu.Lock()
					if !exists {
						response = &datapb.StatReply{State: -2}
					} else {
						response = &datapb.StatReply{Size_: logicalSize}
					}
					storageMu.Unlock()
				default:
					errs <- fmt.Errorf("unexpected method %q", method)
					return
				}
				if err := writeProtoTestResponse(conn, seq, response); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
}

func readProtoTestRequest(conn net.Conn) (uint64, string, []byte, error) {
	header := make([]byte, 32)
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, "", nil, err
	}
	if binary.BigEndian.Uint32(header[0:4]) != 0x46525443 || binary.BigEndian.Uint16(header[4:6]) != 1 ||
		binary.BigEndian.Uint16(header[6:8]) != 0 {
		return 0, "", nil, fmt.Errorf("invalid protobuf RPC request header")
	}
	seq := binary.BigEndian.Uint64(header[8:16])
	serviceLen := binary.BigEndian.Uint32(header[16:20])
	methodLen := binary.BigEndian.Uint32(header[20:24])
	bodyLen := binary.BigEndian.Uint32(header[24:28])
	service := make([]byte, serviceLen)
	method := make([]byte, methodLen)
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(conn, service); err != nil {
		return 0, "", nil, err
	}
	if _, err := io.ReadFull(conn, method); err != nil {
		return 0, "", nil, err
	}
	if _, err := io.ReadFull(conn, body); err != nil {
		return 0, "", nil, err
	}
	expectedService := "osd.rpc_service_osd"
	if string(service) != expectedService {
		return 0, "", nil, fmt.Errorf("unexpected protobuf RPC service %q", service)
	}
	return seq, string(method), body, nil
}

func writeProtoTestResponse(conn net.Conn, seq uint64, message gogoproto.Message) error {
	body, err := gogoproto.Marshal(message)
	if err != nil {
		return err
	}
	header := make([]byte, 32)
	binary.BigEndian.PutUint32(header[0:4], 0x46525443)
	binary.BigEndian.PutUint16(header[4:6], 1)
	binary.BigEndian.PutUint16(header[6:8], 1)
	binary.BigEndian.PutUint64(header[8:16], seq)
	binary.BigEndian.PutUint32(header[24:28], uint32(len(body)))
	if _, err := conn.Write(header); err != nil {
		return err
	}
	_, err = conn.Write(body)
	return err
}
