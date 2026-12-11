package routing

import (
	"bytes"
	"context"
	"fmt"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
)

func (c *Client) DeleteImmutableDecision(ctx context.Context, poolID, pgID, epoch uint64, object string) error {
	request := &monitorpb.Request{Union: &monitorpb.Request_ImmutableDeleteRequest{
		ImmutableDeleteRequest: &monitorpb.ImmutableDecisionQuery{PoolId: poolID, PgId: pgID, PlacementEpoch: epoch, ObjectId: []byte(object)},
	}}
	_, err := queryMonitor(ctx, c, request, func(response *monitorpb.Response) (interface{}, error) {
		decision := response.GetImmutableDecisionResult()
		if decision == nil || decision.GetState() != monitorpb.ImmutableDecisionResult_DELETED || decision.GetPlacementEpoch() != epoch {
			return nil, fmt.Errorf("monitor did not confirm the immutable tombstone")
		}
		return decision, nil
	})
	return err
}

func (c *Client) CommitImmutable(ctx context.Context, poolID, pgID, epoch uint64, object string, digest [32]byte, size uint32) error {
	request := &monitorpb.Request{Union: &monitorpb.Request_ImmutableCommitRequest{
		ImmutableCommitRequest: &monitorpb.ImmutableReserveRequest{
			Query:  &monitorpb.ImmutableDecisionQuery{PoolId: poolID, PgId: pgID, PlacementEpoch: epoch, ObjectId: []byte(object)},
			Sha256: digest[:], Size_: size,
		},
	}}
	_, err := queryMonitor(ctx, c, request, func(response *monitorpb.Response) (interface{}, error) {
		decision := response.GetImmutableDecisionResult()
		if decision == nil || decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED ||
			decision.GetPlacementEpoch() != epoch || decision.GetSize_() != size || !bytes.Equal(decision.GetSha256(), digest[:]) {
			return nil, fmt.Errorf("monitor did not commit the requested immutable identity")
		}
		return decision, nil
	})
	return err
}

func (c *Client) ReserveImmutable(ctx context.Context, poolID, pgID, epoch uint64, object string, digest [32]byte, size uint32) (bool, error) {
	if poolID == 0 || epoch == 0 || object == "" || len(object) > 4096 || size > 4<<20 {
		return false, fmt.Errorf("invalid immutable reservation")
	}
	request := &monitorpb.Request{Union: &monitorpb.Request_ImmutableReserveRequest{
		ImmutableReserveRequest: &monitorpb.ImmutableReserveRequest{
			Query:  &monitorpb.ImmutableDecisionQuery{PoolId: poolID, PgId: pgID, PlacementEpoch: epoch, ObjectId: []byte(object)},
			Sha256: digest[:], Size_: size,
		},
	}}
	result, err := queryMonitor(ctx, c, request, func(response *monitorpb.Response) (interface{}, error) {
		decision := response.GetImmutableDecisionResult()
		if decision == nil || decision.GetPlacementEpoch() != epoch || decision.GetSize_() != size || !bytes.Equal(decision.GetSha256(), digest[:]) {
			return nil, fmt.Errorf("monitor returned a different immutable identity")
		}
		switch decision.GetState() {
		case monitorpb.ImmutableDecisionResult_RESERVED:
			return false, nil
		case monitorpb.ImmutableDecisionResult_COMMITTED:
			return true, nil
		default:
			return nil, fmt.Errorf("monitor returned invalid reservation state %v", decision.GetState())
		}
	})
	if err != nil {
		return false, err
	}
	return result.(bool), nil
}

func (c *Client) ListImmutablePage(ctx context.Context, poolID uint64, prefix, marker string, limit uint32) (*monitorpb.ImmutableListResponse, error) {
	request := &monitorpb.Request{Union: &monitorpb.Request_ImmutableListRequest{
		ImmutableListRequest: &monitorpb.ImmutableListRequest{PoolId: poolID, Prefix: []byte(prefix), Marker: []byte(marker), Limit: limit},
	}}
	result, err := queryMonitor(ctx, c, request, func(response *monitorpb.Response) (interface{}, error) {
		page := response.GetImmutableListResponse()
		if page == nil {
			return nil, fmt.Errorf("monitor returned no immutable list page")
		}
		return page, nil
	})
	if err != nil {
		status := grpcstatus.Convert(err)
		if status.Code() == codes.FailedPrecondition || (status.Code() == codes.Unknown && status.Message() == "unknown payload type") {
			return nil, nil
		}
		return nil, err
	}
	return result.(*monitorpb.ImmutableListResponse), nil
}
