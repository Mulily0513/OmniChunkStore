package immutable

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"syscall"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

func Put(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC, poolID, epoch uint64, object string, payload []byte) error {
	if len(payload) > 4<<20 {
		return fmt.Errorf("immutable payload exceeds 4 MiB")
	}
	targets, err := routes.ResolveImmutableReplicas(ctx, poolID, object)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	size := uint32(len(payload))
	pgID := targets[0].PGID
	leader, err := routes.Resolve(ctx, poolID, object)
	if err != nil {
		return err
	}
	if leader.PGID != pgID || !leader.Immutable {
		return fmt.Errorf("immutable placement changed while resolving decision leader")
	}
	return putWithRaft(ctx, routes, dataRPC, leader, targets, epoch, object, payload, digest, size)
}

func putWithRaft(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC, leader routing.Target, targets []routing.Target, epoch uint64, object string, payload []byte, digest [32]byte, size uint32) error {
	request := &datapb.ImmutableReplicaRequest{
		PoolId: leader.PoolID, PgId: leader.PGID, ObjectName: []byte(object),
		Epoch: epoch, Primary: targets[0].OSDID, Sha256: digest[:], ExpectedSize: size,
		Phase: datapb.ImmutableReplicaRequest_DECISION_RESERVE,
	}
	callLeader := func(phase datapb.ImmutableReplicaRequest_Phase) error {
		attempts := 5
		publish := phase == datapb.ImmutableReplicaRequest_DECISION_PUBLISH_MEMBER
		if publish && ctx != nil {
			if _, bounded := ctx.Deadline(); bounded {
				attempts = 16
			}
		}
		excluded := make(map[int32]struct{})
		return transport.Do(ctx, attempts, func(ctx context.Context) error {
			current, err := routes.ResolveWithExcludedOSDs(ctx, leader.PoolID, object, excluded)
			if err != nil {
				return err
			}
			if current.PGID != leader.PGID || !current.Immutable {
				return fmt.Errorf("immutable Raft decision authority changed")
			}
			request.Phase = phase
			if phase == datapb.ImmutableReplicaRequest_DECISION_PUBLISH_MEMBER {
				request.MemberTarget = current.OSDID
			}
			err = callReplicaOnce(ctx, dataRPC, current, request)
			if errors.Is(err, datardma.ErrNotSent) ||
				(publish && errors.Is(err, transport.ErrUnknownOutcome)) {
				err = &status.StatusError{Service: status.ServiceOSD, Status: status.StatusRetryLater}
			}
			if transport.ShouldRetry(err) {
				if errors.Is(err, transport.ErrConnect) {
					excluded[current.OSDID] = struct{}{}
					if len(excluded) == len(targets) {
						excluded = make(map[int32]struct{})
					}
				}
				routes.Invalidate(leader.PoolID)
			}
			return err
		})
	}
	if err := callLeader(datapb.ImmutableReplicaRequest_DECISION_RESERVE); err != nil {
		return fmt.Errorf("reserve through Raft: %w", err)
	}
	prepareErr := replicate(ctx, dataRPC, targets, epoch, object, payload, digest, size)
	if err := ctx.Err(); err != nil {
		return err
	}
	if prepareErr != nil && !canVerifyAfterPrepare(prepareErr) {
		return fmt.Errorf("prepare Raft replicas: %w", prepareErr)
	}
	if err := callLeader(datapb.ImmutableReplicaRequest_DECISION_COMMIT); err != nil {
		return fmt.Errorf("commit through Raft: %w", err)
	}
	if err := callLeader(datapb.ImmutableReplicaRequest_DECISION_PUBLISH_MEMBER); err != nil {
		return fmt.Errorf("publish on Raft leader: %w", err)
	}
	return nil
}

func replicate(ctx context.Context, dataRPC *transport.DataRPC, targets []routing.Target, epoch uint64, object string, payload []byte, digest [32]byte, size uint32) error {
	if epoch == 0 || object == "" || len(targets) == 0 || size > 4<<20 {
		return fmt.Errorf("invalid immutable replica request")
	}
	placement := targets[0]
	members := make(map[int32]struct{}, len(targets))
	for _, target := range targets {
		if !target.Immutable || target.PoolID != placement.PoolID || target.PGID != placement.PGID || target.OSDID <= 0 {
			return fmt.Errorf("invalid immutable target: %+v", target)
		}
		if _, duplicate := members[target.OSDID]; duplicate {
			return fmt.Errorf("duplicate immutable replica %d", target.OSDID)
		}
		members[target.OSDID] = struct{}{}
	}
	results := make(chan error, len(targets))
	for _, target := range targets {
		go func(target routing.Target) {
			if !dataRPC.Supports(target.Endpoints) {
				results <- fmt.Errorf("immutable replica %d: %w", target.OSDID, transport.ErrNoEndpoint)
				return
			}
			request := &datapb.ImmutableReplicaRequest{
				PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object), Data: payload,
				Phase: datapb.ImmutableReplicaRequest_DECISION_PREPARE, Epoch: epoch, Primary: placement.OSDID,
				Sha256: digest[:], ExpectedSize: size,
			}
			err := callReplica(ctx, dataRPC, target, request)
			if err != nil {
				results <- fmt.Errorf("prepare immutable replica %d: %w", target.OSDID, err)
				return
			}
			results <- nil
		}(target)
	}
	var firstErr error
	for range targets {
		if err := <-results; err != nil && (firstErr == nil ||
			(canVerifyAfterPrepare(firstErr) && !canVerifyAfterPrepare(err))) {
			firstErr = err
		}
	}
	return firstErr
}

func canVerifyAfterPrepare(err error) bool {
	if errors.Is(err, transport.ErrUnknownOutcome) {
		return false
	}
	if errors.Is(err, transport.ErrConnect) || errors.Is(err, transport.ErrNoEndpoint) ||
		errors.Is(err, datardma.ErrNotSent) {
		return true
	}
	var reply *status.StatusError
	return errors.As(err, &reply) && reply.Service == status.ServiceOSD &&
		reply.Status == status.StatusRetryLater
}

func callReplica(ctx context.Context, dataRPC *transport.DataRPC, target routing.Target, request *datapb.ImmutableReplicaRequest) error {
	return transport.Do(ctx, 5, func(ctx context.Context) error {
		return callReplicaOnce(ctx, dataRPC, target, request)
	})
}

func callReplicaOnce(ctx context.Context, dataRPC *transport.DataRPC, target routing.Target, request *datapb.ImmutableReplicaRequest) error {
	reply := &datapb.WriteReply{}
	if err := dataRPC.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, reply); err != nil {
		return err
	}
	switch state := reply.GetState(); state {
	case 0:
		return nil
	case -int32(syscall.ENOENT):
		return syscall.ENOENT
	case -int32(syscall.EEXIST):
		return syscall.EEXIST
	case -int32(syscall.ESTALE):
		return syscall.ESTALE
	case -135:
		return &status.StatusError{Service: status.ServiceOSD, Status: status.StatusNotLeader}
	case -11, -16:
		return &status.StatusError{Service: status.ServiceOSD, Status: status.StatusRetryLater}
	default:
		return fmt.Errorf("state %d", state)
	}
}
