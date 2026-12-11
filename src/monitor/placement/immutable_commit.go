package placement

import (
	"context"
	"errors"

	"monitor/metadata"
	msg "monitor/transport/protocol/generated"
	"omnistorage/sdk/go/replicaverify"
)

func CommitImmutableDecision(ctx context.Context, store *metadata.EtcdClient, verifier *replicaverify.Client, request *msg.ImmutableReserveRequest) (*msg.ImmutableDecisionResult, error) {
	query := request.GetQuery()
	if verifier == nil || len(request.GetSha256()) != 32 || len(query.GetObjectId()) == 0 || len(query.GetObjectId()) > 4096 || request.GetSize_() > 4<<20 {
		return nil, errors.New("invalid immutable commit request")
	}
	pool, pg, object := query.GetPoolId(), query.GetPgId(), string(query.GetObjectId())
	identity := immutableDecision{Epoch: query.GetPlacementEpoch(), Size: request.GetSize_()}
	copy(identity.Digest[:], request.GetSha256())
	decision, err := verifyAndCommitImmutable(ctx, store, pool, pg, object, identity,
		func(ctx context.Context, member int32, shard uint32, primary int32, reserved immutableDecision) error {
			endpoints := immutableVerificationEndpoints(member, shard)
			return verifier.Verify(ctx, endpoints, pool, pg, reserved.Epoch, primary, object, reserved.Digest, reserved.Size)
		})
	if err != nil {
		return nil, err
	}
	return immutableDecisionResult(decision), nil
}

func DeleteImmutableDecision(ctx context.Context, store *metadata.EtcdClient, query *msg.ImmutableDecisionQuery) (*msg.ImmutableDecisionResult, error) {
	if len(query.GetObjectId()) == 0 || len(query.GetObjectId()) > 4096 {
		return nil, errors.New("invalid immutable deletion identity")
	}
	if _, err := immutablePlacement(query.GetPoolId(), query.GetPgId(), query.GetPlacementEpoch()); err != nil {
		return nil, err
	}
	if err := deleteImmutableDecision(ctx, store, query.GetPoolId(), query.GetPgId(), string(query.GetObjectId()), query.GetPlacementEpoch()); err != nil {
		return nil, err
	}
	return &msg.ImmutableDecisionResult{State: msg.ImmutableDecisionResult_DELETED, PlacementEpoch: query.GetPlacementEpoch()}, nil
}

func immutableVerificationEndpoints(member int32, shard uint32) []replicaverify.Endpoint {
	AllOSDInfo.RwMutex.RLock()
	defer AllOSDInfo.RwMutex.RUnlock()
	osd := AllOSDInfo.Osdinfo[OSDID(member)]
	if osd == nil {
		return nil
	}
	osd.RwMutex.RLock()
	defer osd.RwMutex.RUnlock()
	port := osd.ShardedPorts[shard]
	var endpoints []replicaverify.Endpoint
	for _, endpoint := range port.Endpoints {
		if endpoint.Port <= 0 || endpoint.Port > 65535 {
			continue
		}
		result := replicaverify.Endpoint{Address: endpoint.Address, Port: uint16(endpoint.Port)}
		switch msg.EndpointTransport(endpoint.Transport) {
		case msg.EndpointTransport_ENDPOINT_TRANSPORT_TCP:
			result.Transport = replicaverify.TCP
		case msg.EndpointTransport_ENDPOINT_TRANSPORT_RDMA:
			result.Transport = replicaverify.RDMA
		default:
			continue
		}
		endpoints = append(endpoints, result)
	}
	return endpoints
}
