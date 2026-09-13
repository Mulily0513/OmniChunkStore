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
	"testing"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	"google.golang.org/grpc"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	transportretry "omnistorage/sdk/go/internal/transport"
)

func TestMaxChunkSize(t *testing.T) {
	if MaxChunkSize != 4*1024*1024 {
		t.Fatalf("MaxChunkSize = %d, want %d", MaxChunkSize, 4*1024*1024)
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
	info, err := client.Stat(context.Background(), ref)
	if err != nil || info.Size != uint32(4+len(written)) {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	if err := client.Delete(context.Background(), ref); err != nil {
		t.Fatal(err)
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

type fakeMonitorServer struct {
	monitorpb.UnimplementedMonitorServiceServer
	osdPort uint32
}

func (s *fakeMonitorServer) Handle(context.Context, *monitorpb.Request) (*monitorpb.Response, error) {
	return &monitorpb.Response{Union: &monitorpb.Response_GetClusterMapResponse{
		GetClusterMapResponse: &monitorpb.GetClusterMapResponse{
			GomResponse: &monitorpb.GetOsdMapResponse{
				Errorcode: monitorpb.OsdMapErrorCode_ok,
				Osds: []*monitorpb.OsdDynamicInfo{{
					Osdid: 1, Address: "127.0.0.1", Isin: true, Isup: true,
					ShardedPorts: map[uint32]*monitorpb.ShardCore{0: {Port: s.osdPort}},
				}},
			},
			GpmResponse: &monitorpb.GetPgMapResponse{
				Errorcode: map[int32]monitorpb.GetPgMapErrorCode{1: monitorpb.GetPgMapErrorCode_pgMapGetOk},
				Pgs:       map[int32]*monitorpb.PGInfos{1: {Pi: []*monitorpb.PGInfo{{Pgid: 0, Coreindex: 0, Osdid: []int32{1}}}}},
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
				case "get_leader":
					var request datapb.GetLeaderRequest
					if err := gogoproto.Unmarshal(body, &request); err != nil {
						errs <- err
						return
					}
					response = &datapb.GetLeaderReply{
						LeaderId: 1, LeaderAddr: []byte("127.0.0.1"),
						LeaderPort: int32(listener.Addr().(*net.TCPAddr).Port),
					}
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
	if string(service) != "osd.rpc_service_osd" {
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
