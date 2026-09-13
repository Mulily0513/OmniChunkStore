package main

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"time"

	msg "monitor/transport/protocol/generated"

	"github.com/google/uuid"
	grpcgo "google.golang.org/grpc"
)

// monitorRequestSender is the small interface used by admin commands. It
// carries typed protobuf requests directly to the Monitor gRPC service; there
// is no intermediate byte stream or length-prefixed protocol.
type monitorRequestSender interface {
	Send(*msg.Request) error
}

type grpcMonitorClient struct {
	conn      *grpcgo.ClientConn
	client    msg.MonitorServiceClient
	responses chan *msg.Response
	errors    chan error
}

func newGRPCMonitorClient(parent context.Context, address string, timeout time.Duration) (*grpcMonitorClient, error) {
	dialContext, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	conn, err := grpcgo.DialContext(dialContext, address, grpcgo.WithInsecure(), grpcgo.WithBlock())
	if err != nil {
		return nil, err
	}

	return &grpcMonitorClient{
		conn:      conn,
		client:    msg.NewMonitorServiceClient(conn),
		responses: make(chan *msg.Response, 64),
		errors:    make(chan error, 1),
	}, nil
}

func (c *grpcMonitorClient) Send(request *msg.Request) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	response, err := c.client.Handle(ctx, request)
	if err != nil {
		select {
		case c.errors <- err:
		default:
		}
		return err
	}

	c.responses <- response
	return nil
}

func (c *grpcMonitorClient) Close() error {
	return c.conn.Close()
}

func sendClientReqeust(request *msg.Request, sender monitorRequestSender) error {
	if err := sender.Send(request); err != nil {
		log.Println("Error sending Monitor request:", err)
		return err
	}
	return nil
}

func sendCreatePoolRequest(conn monitorRequestSender) {
	request := &msg.Request{
		Union: &msg.Request_CreatePoolRequest{
			CreatePoolRequest: &msg.CreatePoolRequest{
				Name:          *poolname,
				Pgsize:        int32(*pgsize),
				Pgcount:       int32(*pgcount),
				Failuredomain: *failureDomain,
				Root:          "defaultroot",
			},
		},
	}
	sendClientReqeust(request, conn)
}

func sendDeletePoolRequest(conn monitorRequestSender) {
	request := &msg.Request{
		Union: &msg.Request_DeletePoolRequest{
			DeletePoolRequest: &msg.DeletePoolRequest{Name: *poolname},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendGetPgMapRequest(conn monitorRequestSender) {
	request := &msg.Request{
		Union: &msg.Request_GetPgmapRequest{
			GetPgmapRequest: &msg.GetPgMapRequest{PoolVersions: make(map[int32]int64)},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendGetOsdMapRequest(conn monitorRequestSender, mapVersion int64) {
	request := &msg.Request{
		Union: &msg.Request_GetOsdmapRequest{
			GetOsdmapRequest: &msg.GetOsdMapRequest{
				Osdid:          int32(*osdid),
				Currentversion: mapVersion,
			},
		},
	}
	sendClientReqeust(request, conn)
}

func sendListPoolsRequest(conn monitorRequestSender) {
	request := &msg.Request{
		Union: &msg.Request_ListPoolsRequest{
			ListPoolsRequest: &msg.ListPoolsRequest{},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendApplyIDRequest(conn monitorRequestSender, uuidstring string, counter int) {
	for i := 0; i < counter; i++ {
		requestUUID := uuidstring
		if counter > 1 {
			requestUUID = uuid.New().String()
		}
		request := &msg.Request{
			Union: &msg.Request_ApplyIdRequest{
				ApplyIdRequest: &msg.ApplyIDRequest{Uuid: requestUUID},
			},
		}
		sendClientReqeust(request, conn)
		time.Sleep(100 * time.Millisecond)
	}
}

func clientSendStopRequest(conn monitorRequestSender) {
	request := &msg.Request{
		Union: &msg.Request_OsdStopRequest{
			OsdStopRequest: &msg.OsdStopRequest{Id: int32(*osdid)},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendBootRequest(conn monitorRequestSender, hosts int, responseChan chan ResponseChanData) {
	if *fakeHostCount == 0 {
		request := &msg.Request{
			Union: &msg.Request_BootRequest{
				BootRequest: &msg.BootRequest{
					OsdId:        int32(*osdid),
					Uuid:         *uid,
					Size_:        int64(*size),
					Address:      *address,
					ShardedPorts: map[uint32]*msg.ShardCore{},
					Host:         *hostname,
				},
			},
		}
		sendClientReqeust(request, conn)
		return
	}

	for {
		select {
		case rc := <-responseChan:
			fmt.Printf("using osdid %d to boot a osd\r\n", rc.osdid)
			suffix := strconv.Itoa(int(rc.osdid)%hosts + 1)
			request := &msg.Request{
				Union: &msg.Request_BootRequest{
					BootRequest: &msg.BootRequest{
						OsdId:        rc.osdid,
						Uuid:         rc.uuid,
						Size_:        1024,
						Address:      "192.168.1." + suffix,
						ShardedPorts: map[uint32]*msg.ShardCore{},
						Host:         "fbhost" + suffix,
					},
				},
			}
			sendClientReqeust(request, conn)
		}
	}
}

func clientSendOutOsd(conn monitorRequestSender, osdID int) {
	request := &msg.Request{
		Union: &msg.Request_OsdOutRequest{
			OsdOutRequest: &msg.OsdOutRequest{Osdid: int32(osdID)},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendInOsd(conn monitorRequestSender, osdID int) {
	request := &msg.Request{
		Union: &msg.Request_OsdInRequest{
			OsdInRequest: &msg.OsdInRequest{Osdid: int32(osdID)},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendNoReblance(conn monitorRequestSender, enabled bool) {
	request := &msg.Request{
		Union: &msg.Request_NoReblanceRequest{
			NoReblanceRequest: &msg.NoReblanceRequest{Set: enabled},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendNoOut(conn monitorRequestSender, enabled bool) {
	request := &msg.Request{
		Union: &msg.Request_NoOutRequest{
			NoOutRequest: &msg.NoOutRequest{Set: enabled},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendStatus(conn monitorRequestSender) {
	request := &msg.Request{
		Union: &msg.Request_GetClusterStatusRequest{
			GetClusterStatusRequest: &msg.GetClusterStatusRequest{},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendOsdConfig(conn monitorRequestSender) {
	request := &msg.Request{
		Union: &msg.Request_OsdConfigRequest{
			OsdConfigRequest: &msg.OsdConfigRequest{Osdid: int32(*osdid)},
		},
	}
	sendClientReqeust(request, conn)
}

func clientSendGetPgOsds(conn monitorRequestSender, poolID int) {
	poolIDs := make([]int32, 0, 1)
	if poolID != 0 {
		poolIDs = append(poolIDs, int32(poolID))
	}
	request := &msg.Request{
		Union: &msg.Request_PgOsdInfoRequest{
			PgOsdInfoRequest: &msg.GetPgOsdInfoRequest{PoolIds: poolIDs},
		},
	}
	sendClientReqeust(request, conn)
}
