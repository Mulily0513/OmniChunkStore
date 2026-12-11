package placement

import (
	"context"
	"errors"
	"syscall"
	"time"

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

func VerifyImmutableRepair(ctx context.Context, store *metadata.EtcdClient, verifier *replicaverify.Client,
	request *msg.ImmutableReserveRequest, member int32) error {
	query := request.GetQuery()
	if verifier == nil || len(request.GetSha256()) != 32 || len(query.GetObjectId()) == 0 || len(query.GetObjectId()) > 4096 || request.GetSize_() > 4<<20 {
		return errors.New("invalid immutable repair verification request")
	}
	pool, pg, object := query.GetPoolId(), query.GetPgId(), string(query.GetObjectId())
	identity := immutableDecision{Epoch: query.GetPlacementEpoch(), Size: request.GetSize_()}
	copy(identity.Digest[:], request.GetSha256())
	return completeImmutableRepair(ctx, store, pool, pg, object, identity, member, func(ctx context.Context) error {
		placement, err := immutablePlacement(pool, pg, identity.Epoch)
		if err != nil {
			return err
		}
		for _, current := range placement.OsdList {
			if int32(current) != member {
				continue
			}
			primary := int32(placement.OsdList[0])
			endpoints := immutableVerificationEndpoints(member, placement.CoreIndex)
			publish := func() error {
				return verifier.PublishRepair(ctx, endpoints, pool, pg, identity.Epoch, primary, object, identity.Digest, identity.Size)
			}
			if err := publish(); !errors.Is(err, syscall.ENOENT) {
				return err
			}
			deadline, bounded := ctx.Deadline()
			var sourceBudget time.Duration
			if bounded && len(placement.OsdList) > 1 {
				sourceBudget = time.Until(deadline) / 2 / time.Duration(len(placement.OsdList)-1)
			}
			for _, source := range placement.OsdList {
				if int32(source) == member {
					continue
				}
				sourceEndpoints := immutableVerificationEndpoints(int32(source), placement.CoreIndex)
				sourceCtx := ctx
				cancelSource := func() {}
				if bounded {
					sourceCtx, cancelSource = context.WithTimeout(ctx, sourceBudget)
				}
				copyErr := verifier.CopyRepair(sourceCtx, sourceEndpoints, pool, pg, identity.Epoch, primary, object, identity.Digest, identity.Size, member)
				cancelSource()
				if copyErr == nil {
					return publish()
				}
			}
			return errors.New("no immutable replica could supply repair data")
		}
		return errors.New("immutable repair target is not a placement member")
	})
}

func DeleteImmutableDecision(ctx context.Context, store *metadata.EtcdClient, verifier *replicaverify.Client, query *msg.ImmutableDecisionQuery) (*msg.ImmutableDecisionResult, error) {
	if verifier == nil || len(query.GetObjectId()) == 0 || len(query.GetObjectId()) > 4096 {
		return nil, errors.New("invalid immutable deletion identity")
	}
	pool, pg, epoch, object := query.GetPoolId(), query.GetPgId(), query.GetPlacementEpoch(), string(query.GetObjectId())
	placement, err := immutablePlacement(pool, pg, epoch)
	if err != nil {
		return nil, err
	}
	members := make([]int32, 0, len(placement.OsdList))
	for _, member := range placement.OsdList {
		members = append(members, int32(member))
	}
	decision, err := beginImmutableDelete(ctx, store, pool, pg, object, epoch, members)
	if err != nil {
		return nil, err
	}
	if err := resumeImmutableDelete(ctx, store, verifier, pool, pg, object, decision); err != nil {
		return nil, err
	}
	return &msg.ImmutableDecisionResult{State: msg.ImmutableDecisionResult_DELETED, PlacementEpoch: epoch}, nil
}

func resumeImmutableDelete(ctx context.Context, store *metadata.EtcdClient, verifier *replicaverify.Client,
	pool, pg uint64, object string, decision immutableDecision) error {
	if decision.State == immutableDeleted {
		return nil
	}
	placement, err := immutablePlacement(pool, pg, decision.Epoch)
	if err != nil {
		return err
	}
	var firstError error
	for _, member := range decision.PendingDelete {
		endpoints := immutableVerificationEndpoints(member, placement.CoreIndex)
		err := verifier.RemoveReplica(ctx, endpoints, pool, pg, decision.Epoch, int32(placement.OsdList[0]), object)
		if err == nil {
			_, err = acknowledgeImmutableDelete(ctx, store, pool, pg, object, decision.Epoch, member)
		}
		if err != nil && firstError == nil {
			firstError = err
		}
	}
	return firstError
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
