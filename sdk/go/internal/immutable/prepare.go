package immutable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"syscall"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

func Delete(ctx context.Context, routes *routing.Client, poolID, epoch uint64, object string) error {
	targets, err := routes.ResolveImmutableReplicas(ctx, poolID, object)
	if err != nil {
		return err
	}
	return routes.DeleteImmutableDecision(ctx, poolID, targets[0].PGID, epoch, object)
}

func Put(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC, chaser *Chaser, poolID, epoch uint64, object string, payload []byte) error {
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
	if leader.ImmutableDecisionRaft {
		return putWithRaft(ctx, routes, dataRPC, leader, targets, epoch, object, payload, digest, size)
	}
	committed, err := routes.ReserveImmutable(ctx, poolID, pgID, epoch, object, digest, size)
	if err != nil {
		return err
	}
	if committed {
		return publishPut(ctx, routes, dataRPC, chaser, targets, epoch, object, payload, digest, size, true)
	}
	prepareErr := replicate(ctx, dataRPC, targets, epoch, object, payload, digest, size, datapb.ImmutableReplicaRequest_CLIENT_PREPARE)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := routes.CommitImmutable(ctx, poolID, pgID, epoch, object, digest, size); err != nil {
		if prepareErr != nil {
			return fmt.Errorf("immutable prepare: %v; commit: %w", prepareErr, err)
		}
		return err
	}
	return publishPut(ctx, routes, dataRPC, chaser, targets, epoch, object, payload, digest, size, false)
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
			if current.PGID != leader.PGID || !current.ImmutableDecisionRaft {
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
	prepareErr := replicate(ctx, dataRPC, targets, epoch, object, payload, digest, size, datapb.ImmutableReplicaRequest_DECISION_PREPARE)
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

func publishPut(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC, chaser *Chaser, targets []routing.Target, epoch uint64, object string, payload []byte, digest [32]byte, size uint32, repairMissing bool) error {
	var repairPayload []byte
	if repairMissing {
		repairPayload = payload
	}
	published, err := replicateCount(ctx, dataRPC, targets, epoch, object, repairPayload, digest, size,
		datapb.ImmutableReplicaRequest_CLIENT_PUBLISH, repairMissing)
	if err == nil || published == 0 {
		return err
	}
	decision, queryErr := routes.QueryImmutableDecision(ctx, targets[0].PoolID, targets[0].PGID, epoch, object)
	if queryErr != nil {
		return fmt.Errorf("immutable publish: %v; confirm handoff: %w", err, queryErr)
	}
	if !confirmsHandoff(decision, digest, size) {
		return err
	}
	if chaser != nil {
		chaser.start(routes, dataRPC, targets[0].PoolID, targets[0].PGID, epoch, object, payload, digest, size)
	}
	return nil
}

func confirmsHandoff(decision *monitorpb.ImmutableDecisionResult, digest [32]byte, size uint32) bool {
	return decision.GetState() == monitorpb.ImmutableDecisionResult_COMMITTED && decision.GetDurableReplicaHandoff() &&
		decision.GetSize_() == size && bytes.Equal(decision.GetSha256(), digest[:])
}

func ReserveAndPrepare(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC, poolID, epoch uint64, object string, payload []byte) error {
	if len(payload) > 4<<20 {
		return fmt.Errorf("immutable payload exceeds 4 MiB")
	}
	targets, err := routes.ResolveImmutableReplicas(ctx, poolID, object)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	size := uint32(len(payload))
	committed, err := routes.ReserveImmutable(ctx, poolID, targets[0].PGID, epoch, object, digest, size)
	if err != nil || committed {
		return err
	}
	return replicate(ctx, dataRPC, targets, epoch, object, payload, digest, size, datapb.ImmutableReplicaRequest_CLIENT_PREPARE)
}

func Prepare(ctx context.Context, dataRPC *transport.DataRPC, targets []routing.Target, epoch uint64, object string, payload []byte) error {
	if len(payload) > 4<<20 {
		return fmt.Errorf("immutable payload exceeds 4 MiB")
	}
	return replicate(ctx, dataRPC, targets, epoch, object, payload, sha256.Sum256(payload), uint32(len(payload)), datapb.ImmutableReplicaRequest_CLIENT_PREPARE)
}

func Verify(ctx context.Context, dataRPC *transport.DataRPC, targets []routing.Target, epoch uint64, object string, digest [32]byte, size uint32) error {
	return replicate(ctx, dataRPC, targets, epoch, object, nil, digest, size, datapb.ImmutableReplicaRequest_VERIFY)
}

func Publish(ctx context.Context, dataRPC *transport.DataRPC, targets []routing.Target, epoch uint64, object string, digest [32]byte, size uint32) error {
	return replicate(ctx, dataRPC, targets, epoch, object, nil, digest, size, datapb.ImmutableReplicaRequest_CLIENT_PUBLISH)
}

func PublishReplica(ctx context.Context, dataRPC *transport.DataRPC, primary int32, target routing.Target, epoch uint64, object string, digest [32]byte, size uint32) error {
	return callReplica(ctx, dataRPC, target, &datapb.ImmutableReplicaRequest{
		PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object),
		Phase: datapb.ImmutableReplicaRequest_CLIENT_PUBLISH, Epoch: epoch, Primary: primary,
		Sha256: digest[:], ExpectedSize: size,
	})
}

func MatchesCommittedRead(payload, digest []byte, size, offset, length uint32, body []byte) bool {
	if uint64(len(payload)) != uint64(size) {
		return false
	}
	actual := sha256.Sum256(payload)
	if !bytes.Equal(actual[:], digest) {
		return false
	}
	start, end := uint64(offset), uint64(offset)+uint64(length)
	if start > uint64(size) {
		start = uint64(size)
	}
	if end > uint64(size) {
		end = uint64(size)
	}
	return bytes.Equal(payload[start:end], body)
}

func RepairPrimary(ctx context.Context, dataRPC *transport.DataRPC, primary routing.Target, epoch uint64, object string, payload []byte) error {
	return replicateWithRepair(ctx, dataRPC, []routing.Target{primary}, epoch, object, payload,
		sha256.Sum256(payload), uint32(len(payload)), datapb.ImmutableReplicaRequest_CLIENT_PUBLISH, true)
}

func replicate(ctx context.Context, dataRPC *transport.DataRPC, targets []routing.Target, epoch uint64, object string, payload []byte, digest [32]byte, size uint32, phase datapb.ImmutableReplicaRequest_Phase) error {
	return replicateWithRepair(ctx, dataRPC, targets, epoch, object, payload, digest, size, phase, false)
}

func replicateWithRepair(ctx context.Context, dataRPC *transport.DataRPC, targets []routing.Target, epoch uint64, object string, payload []byte, digest [32]byte, size uint32, phase datapb.ImmutableReplicaRequest_Phase, repairMissing bool) error {
	_, err := replicateCount(ctx, dataRPC, targets, epoch, object, payload, digest, size, phase, repairMissing)
	return err
}

func replicateCount(ctx context.Context, dataRPC *transport.DataRPC, targets []routing.Target, epoch uint64, object string, payload []byte, digest [32]byte, size uint32, phase datapb.ImmutableReplicaRequest_Phase, repairMissing bool) (int, error) {
	if epoch == 0 || object == "" || len(targets) == 0 || size > 4<<20 {
		return 0, fmt.Errorf("invalid immutable replica request")
	}
	placement := targets[0]
	members := make(map[int32]struct{}, len(targets))
	for _, target := range targets {
		if !target.Immutable || target.PoolID != placement.PoolID || target.PGID != placement.PGID || target.OSDID <= 0 {
			return 0, fmt.Errorf("invalid immutable target: %+v", target)
		}
		if _, duplicate := members[target.OSDID]; duplicate {
			return 0, fmt.Errorf("duplicate immutable replica %d", target.OSDID)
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
				Phase: phase, Epoch: epoch, Primary: placement.OSDID,
				Sha256: digest[:], ExpectedSize: size,
			}
			if repairMissing {
				request.Data = nil
			}
			err := callReplica(ctx, dataRPC, target, request)
			if repairMissing && errors.Is(err, syscall.ENOENT) {
				prepare := *request
				prepare.Data = payload
				prepare.Phase = datapb.ImmutableReplicaRequest_CLIENT_PREPARE
				if err = callReplica(ctx, dataRPC, target, &prepare); err == nil {
					err = callReplica(ctx, dataRPC, target, request)
				}
			}
			if err != nil {
				results <- fmt.Errorf("%s immutable replica %d: %w", phase, target.OSDID, err)
				return
			}
			results <- nil
		}(target)
	}
	var firstErr error
	succeeded := 0
	for range targets {
		if err := <-results; err == nil {
			succeeded++
		} else if firstErr == nil || (phase == datapb.ImmutableReplicaRequest_DECISION_PREPARE &&
			canVerifyAfterPrepare(firstErr) && !canVerifyAfterPrepare(err)) {
			firstErr = err
		}
	}
	return succeeded, firstErr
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
