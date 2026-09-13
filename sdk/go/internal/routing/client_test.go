package routing

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	"google.golang.org/grpc"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

func TestResolveUsesMonitorRPCAndOSDLeaderLookup(t *testing.T) {
	osdListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer osdListener.Close()
	osdDone := make(chan error, 1)
	go func() {
		conn, acceptErr := osdListener.Accept()
		if acceptErr != nil {
			osdDone <- acceptErr
			return
		}
		defer conn.Close()
		seq, service, method, body, readErr := readProtoRequest(conn)
		if readErr != nil {
			osdDone <- readErr
			return
		}
		if service != "osd.rpc_service_osd" || method != "get_leader" {
			osdDone <- fmt.Errorf("unexpected leader request: service=%q method=%q", service, method)
			return
		}
		var request datapb.GetLeaderRequest
		if readErr := gogoproto.Unmarshal(body, &request); readErr != nil {
			osdDone <- readErr
			return
		}
		osdDone <- writeProtoResponse(conn, seq, &datapb.GetLeaderReply{
			State: 0, LeaderId: 1, LeaderPort: 14000, LeaderAddr: []byte("127.0.0.1"),
		})
	}()

	monitorListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer monitorListener.Close()
	monitorServer := grpc.NewServer()
	monitorpb.RegisterMonitorServiceServer(monitorServer, &placementMonitorServer{
		osdPort: uint32(osdListener.Addr().(*net.TCPAddr).Port),
	})
	monitorDone := make(chan struct{})
	go func() {
		_ = monitorServer.Serve(monitorListener)
		close(monitorDone)
	}()

	client, err := New([]string{monitorListener.Addr().String()}, datatcp.New(time.Second, time.Second))
	if err != nil {
		t.Fatal(err)
	}
	target, err := client.Resolve(context.Background(), 1, "chunk-1")
	if err != nil {
		t.Fatal(err)
	}
	if target.PGID != 0 || target.OSDID != 1 || target.Host != "127.0.0.1" || target.Port != 14000 {
		t.Fatalf("target = %+v", target)
	}
	monitorServer.Stop()
	<-monitorDone
	if err := <-osdDone; err != nil {
		t.Fatal(err)
	}
}

func TestContainsReplica(t *testing.T) {
	if !containsReplica([]int32{1, 2, 3}, 2) {
		t.Fatal("containsReplica returned false for a member")
	}
	if containsReplica([]int32{1, 2, 3}, 9) {
		t.Fatal("containsReplica returned true for a non-member")
	}
}

type placementMonitorServer struct {
	monitorpb.UnimplementedMonitorServiceServer
	osdPort uint32
}

func (s *placementMonitorServer) Handle(_ context.Context, request *monitorpb.Request) (*monitorpb.Response, error) {
	clusterRequest := request.GetGetClusterMapRequest()
	if clusterRequest == nil || clusterRequest.GetGpmRequest().GetPoolVersions()[1] != -1 {
		return nil, fmt.Errorf("unexpected cluster map request")
	}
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

func readProtoRequest(conn net.Conn) (uint64, string, string, []byte, error) {
	header := make([]byte, 32)
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, "", "", nil, err
	}
	if binary.BigEndian.Uint32(header[0:4]) != 0x46525443 || binary.BigEndian.Uint16(header[4:6]) != 1 ||
		binary.BigEndian.Uint16(header[6:8]) != 0 {
		return 0, "", "", nil, fmt.Errorf("invalid protobuf RPC request header")
	}
	seq := binary.BigEndian.Uint64(header[8:16])
	serviceLen := binary.BigEndian.Uint32(header[16:20])
	methodLen := binary.BigEndian.Uint32(header[20:24])
	bodyLen := binary.BigEndian.Uint32(header[24:28])
	service := make([]byte, serviceLen)
	method := make([]byte, methodLen)
	body := make([]byte, bodyLen)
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

func writeProtoResponse(conn net.Conn, seq uint64, message gogoproto.Message) error {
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

func TestNormalizeMonitorAddress(t *testing.T) {
	if got := normalizeMonitorAddress("monitor1"); got != "monitor1:3333" {
		t.Fatalf("normalized monitor = %q", got)
	}
	if got := normalizeMonitorAddress("127.0.0.1:4444"); got != "127.0.0.1:4444" {
		t.Fatalf("normalized monitor = %q", got)
	}
}
