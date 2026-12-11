package routing

import (
	"bytes"
	"context"
	"fmt"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
)

func (c *Client) ReserveImmutable(ctx context.Context, poolID, pgID, epoch uint64, object string, digest [32]byte, size uint32) (bool, error) {
	if poolID == 0 || epoch == 0 || object == "" || len(object) > 4096 || size > 4<<20 {
		return false, fmt.Errorf("invalid immutable reservation")
	}
	request := &monitorpb.Request{Union: &monitorpb.Request_ImmutableReserveRequest{
		ImmutableReserveRequest: &monitorpb.ImmutableReserveRequest{
			Query: &monitorpb.ImmutableDecisionQuery{PoolId: poolID, PgId: pgID, PlacementEpoch: epoch, ObjectId: []byte(object)},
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
