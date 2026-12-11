package replicaverify

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/status"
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
	verify := func(ctx context.Context) error {
		return client.replicaOperation(ctx, endpoints, pool, pg, epoch, primary, object, digest, size, datapb.ImmutableReplicaRequest_VERIFY, 0)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	err := verify(ctx)
	if errors.Is(err, transport.ErrUnknownOutcome) && ctx.Err() == nil {
		return verify(ctx)
	}
	return err
}

func (client *Client) PublishRepair(ctx context.Context, endpoints []Endpoint, pool, pg, epoch uint64, primary int32, object string, digest [32]byte, size uint32) error {
	return client.replicaOperation(ctx, endpoints, pool, pg, epoch, primary, object, digest, size, datapb.ImmutableReplicaRequest_CLIENT_PUBLISH, 0)
}

func (client *Client) RemoveReplica(ctx context.Context, endpoints []Endpoint, pool, pg, epoch uint64, primary int32, object string) error {
	replay := true
	return transport.Do(ctx, 3, func(ctx context.Context) error {
		err := client.replicaOperation(ctx, endpoints, pool, pg, epoch, primary, object, [32]byte{}, 0, datapb.ImmutableReplicaRequest_REMOVE, 0)
		if replay && errors.Is(err, transport.ErrUnknownOutcome) {
			replay = false
			if ctx.Err() == nil {
				return client.replicaOperation(ctx, endpoints, pool, pg, epoch, primary, object, [32]byte{}, 0, datapb.ImmutableReplicaRequest_REMOVE, 0)
			}
		}
		return err
	})
}

func (client *Client) CopyRepair(ctx context.Context, endpoints []Endpoint, pool, pg, epoch uint64, primary int32, object string, digest [32]byte, size uint32, target int32) error {
	return transport.Do(ctx, 5, func(ctx context.Context) error {
		return client.replicaOperation(ctx, endpoints, pool, pg, epoch, primary, object, digest, size, datapb.ImmutableReplicaRequest_REPAIR_SOURCE, target)
	})
}

func (client *Client) replicaOperation(ctx context.Context, endpoints []Endpoint, pool, pg, epoch uint64, primary int32, object string,
	digest [32]byte, size uint32, phase datapb.ImmutableReplicaRequest_Phase, target int32) error {
	request := &datapb.ImmutableReplicaRequest{
		PoolId: pool, PgId: pg, Epoch: epoch, Primary: primary,
		ObjectName: []byte(object), Sha256: digest[:], ExpectedSize: size,
		Phase: phase, RepairTarget: target,
	}
	reply := &datapb.WriteReply{}
	if err := client.data.CallProto(ctx, endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, reply); err != nil {
		return err
	}
	if state := reply.GetState(); state != 0 {
		if state == -int32(syscall.ENOENT) {
			return syscall.ENOENT
		}
		if state == -int32(syscall.EAGAIN) || state == -int32(syscall.EBUSY) {
			return &status.StatusError{Service: status.ServiceOSD, Status: status.StatusRetryLater}
		}
		return fmt.Errorf("immutable verification rejected: state %d", state)
	}
	return nil
}

type PublishedEntry struct {
	Name string
	Size uint32
}

func (client *Client) ListPublished(ctx context.Context, endpoints []Endpoint, pool, pg uint64, marker string, limit uint32) ([]PublishedEntry, bool, error) {
	request := &datapb.ListRequest{PoolId: pool, PgId: pg, Marker: []byte(marker), Limit: limit}
	reply := &datapb.ListReply{}
	if err := client.data.CallProto(ctx, endpoints, "osd.rpc_service_osd", "process_list", request, reply); err != nil {
		return nil, false, err
	}
	if reply.GetState() != 0 {
		return nil, false, fmt.Errorf("immutable published enumeration rejected: state %d", reply.GetState())
	}
	entries := make([]PublishedEntry, 0, len(reply.GetEntries()))
	for _, entry := range reply.GetEntries() {
		entries = append(entries, PublishedEntry{Name: string(entry.GetObjectName()), Size: entry.GetSize_()})
	}
	return entries, reply.GetHasMore(), nil
}
