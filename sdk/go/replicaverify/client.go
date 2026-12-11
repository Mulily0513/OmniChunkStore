package replicaverify

import (
	"context"
	"fmt"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

type Endpoint = transport.Endpoint

const (
	TCP  = transport.TCP
	RDMA = transport.RDMA
)

type Client struct {
	data *transport.DataRPC
}

func New(timeout time.Duration) *Client {
	rdma, _ := datardma.New(timeout)
	return &Client{data: transport.NewDataRPC(datatcp.New(timeout, timeout, 0), rdma)}
}

func (client *Client) Close() error {
	return client.data.Close()
}

func (client *Client) Verify(ctx context.Context, endpoints []Endpoint, pool, pg, epoch uint64, primary int32, object string, digest [32]byte, size uint32) error {
	request := &datapb.ImmutableReplicaRequest{
		PoolId: pool, PgId: pg, Epoch: epoch, Primary: primary,
		ObjectName: []byte(object), Sha256: digest[:], ExpectedSize: size,
		Phase: datapb.ImmutableReplicaRequest_VERIFY,
	}
	reply := &datapb.WriteReply{}
	if err := client.data.CallProto(ctx, endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, reply); err != nil {
		return err
	}
	if state := reply.GetState(); state != 0 {
		return fmt.Errorf("immutable verification rejected: state %d", state)
	}
	return nil
}
