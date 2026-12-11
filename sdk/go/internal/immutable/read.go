package immutable

import (
	"bytes"
	"context"
	"errors"
	"time"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

var ErrCorruptRead = errors.New("immutable replica does not match committed payload")
var ErrAbsent = errors.New("immutable object is not visible")

func RecoverStat(ctx context.Context, routes *routing.Client, pool, epoch uint64, object string) (uint32, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	leader, err := routes.Resolve(ctx, pool, object)
	if err != nil {
		return 0, false, err
	}
	if !leader.Immutable || leader.ImmutableDecisionRaft {
		return 0, false, nil
	}
	targets, err := routes.ResolveImmutableReplicas(ctx, pool, object)
	if err != nil {
		return 0, false, ctx.Err()
	}
	decision, err := routes.QueryImmutableDecision(ctx, pool, targets[0].PGID, epoch, object)
	if err != nil {
		return 0, false, err
	}
	switch decision.GetState() {
	case monitorpb.ImmutableDecisionResult_COMMITTED:
		return decision.GetSize_(), true, nil
	case monitorpb.ImmutableDecisionResult_RESERVED, monitorpb.ImmutableDecisionResult_DELETED:
		return 0, false, ErrAbsent
	}
	return 0, false, nil
}

var ErrDeletedRead = errors.New("immutable object was deleted during read repair")

func VerifyRead(ctx context.Context, decision *monitorpb.ImmutableDecisionResult, offset, length uint32,
	body []byte, readFull func(context.Context, uint32) ([]byte, error)) ([]byte, error) {
	size := decision.GetSize_()
	if size > 4<<20 {
		return nil, ErrCorruptRead
	}
	payload, err := readFull(ctx, size)
	if err != nil {
		return nil, err
	}
	if !MatchesCommittedRead(payload, decision.GetSha256(), size, offset, length, body) {
		return nil, ErrCorruptRead
	}
	return payload, nil
}

func RepairRead(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC,
	primary routing.Target, epoch uint64, object string, payload []byte, decision *monitorpb.ImmutableDecisionResult) error {
	repairCtx, cancel := context.WithTimeout(ctx, time.Second)
	err := RepairPrimary(repairCtx, dataRPC, primary, epoch, object, payload)
	cancel()
	if err == nil {
		return nil
	}
	current, queryErr := routes.QueryImmutableDecision(ctx, primary.PoolID, primary.PGID, epoch, object)
	if queryErr != nil {
		return queryErr
	}
	if current.GetState() == monitorpb.ImmutableDecisionResult_DELETED {
		return ErrDeletedRead
	}
	if current.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED ||
		current.GetSize_() != decision.GetSize_() || !bytes.Equal(current.GetSha256(), decision.GetSha256()) {
		return err
	}
	return nil
}
func BackupRead(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC,
	pool, epoch uint64, object string, offset, length uint32,
	read func(context.Context, routing.Target) ([]byte, error),
	readFull func(context.Context, routing.Target, uint32) ([]byte, error), original error, initialMiss bool) ([]byte, error) {
	verify := func(ctx context.Context, target routing.Target, decision *monitorpb.ImmutableDecisionResult, body []byte) ([]byte, error) {
		return VerifyRead(ctx, decision, offset, length, body, func(ctx context.Context, size uint32) ([]byte, error) {
			return readFull(ctx, target, size)
		})
	}
	if ctx == nil {
		ctx = context.Background()
	}
	leader, err := routes.Resolve(ctx, pool, object)
	if err != nil || !leader.Immutable || leader.ImmutableDecisionRaft {
		return nil, original
	}
	targets, err := routes.ResolveImmutableReplicas(ctx, pool, object)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || len(targets) == 0 {
		return nil, original
	}
	var sawCorrupt bool
	for _, target := range targets {
		if !dataRPC.Supports(target.Endpoints) {
			continue
		}
		body, err := read(ctx, target)
		if err != nil {
			continue
		}
		decision, err := routes.QueryImmutableDecision(ctx, pool, target.PGID, epoch, object)
		if err != nil {
			return nil, err
		}
		switch decision.GetState() {
		case monitorpb.ImmutableDecisionResult_COMMITTED:
			if initialMiss {
				payload, err := verify(ctx, target, decision, body)
				if errors.Is(err, ErrCorruptRead) {
					sawCorrupt = true
					continue
				}
				if err != nil {
					return nil, err
				}
				if err := RepairRead(ctx, routes, dataRPC, targets[0], epoch, object, payload, decision); err != nil {
					return nil, err
				}
				return body, nil
			}
			if _, err := verify(ctx, target, decision, body); err != nil {
				sawCorrupt = sawCorrupt || errors.Is(err, ErrCorruptRead)
				continue
			}
			return body, nil
		case monitorpb.ImmutableDecisionResult_RESERVED, monitorpb.ImmutableDecisionResult_DELETED:
			return nil, ErrAbsent
		}
		return nil, original
	}
	primary := targets[0]
	decision, err := routes.QueryImmutableDecision(ctx, pool, primary.PGID, epoch, object)
	if err != nil && initialMiss {
		return nil, err
	}
	if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED {
		if err != nil && sawCorrupt {
			return nil, ErrCorruptRead
		}
		if err == nil {
			switch decision.GetState() {
			case monitorpb.ImmutableDecisionResult_RESERVED, monitorpb.ImmutableDecisionResult_DELETED:
				return nil, ErrAbsent
			}
		}
		return nil, original
	}
	var digest [32]byte
	copy(digest[:], decision.GetSha256())
	for _, target := range targets {
		if !dataRPC.Supports(target.Endpoints) {
			continue
		}
		attemptCtx, cancel := context.WithTimeout(ctx, time.Second)
		err := PublishReplica(attemptCtx, dataRPC, primary.OSDID, target, epoch, object, digest, decision.GetSize_())
		var body []byte
		if err == nil {
			body, err = read(attemptCtx, target)
		}
		if err == nil {
			_, err = verify(attemptCtx, target, decision, body)
			sawCorrupt = sawCorrupt || errors.Is(err, ErrCorruptRead)
		}
		cancel()
		if err != nil {
			continue
		}
		current, err := routes.QueryImmutableDecision(ctx, pool, primary.PGID, epoch, object)
		if err != nil {
			return nil, err
		}
		if current.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED || current.GetSize_() != decision.GetSize_() || !bytes.Equal(current.GetSha256(), digest[:]) {
			return nil, ErrAbsent
		}
		return body, nil
	}
	if sawCorrupt {
		return nil, ErrCorruptRead
	}
	if initialMiss {
		return nil, errors.New("committed immutable payload is not readable from any replica")
	}
	return nil, original
}
