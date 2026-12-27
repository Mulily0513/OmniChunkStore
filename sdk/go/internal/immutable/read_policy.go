package immutable

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

type ReplicaAttempt uint8

const (
	ReplicaInitial ReplicaAttempt = iota
	ReplicaBackup
	ReplicaFailover
	ReplicaAttemptCount
)

type ReadPolicy struct {
	sequence  uint64
	OnAttempt func(ReplicaAttempt)
}

var readSeed = uint64(time.Now().UnixNano())

func NewReadPolicy() ReadPolicy { return ReadPolicy{sequence: atomic.AddUint64(&readSeed, 1)} }

func (policy *ReadPolicy) observeAttempt(sent int, backup bool) {
	if policy.OnAttempt == nil {
		return
	}
	switch {
	case backup:
		policy.OnAttempt(ReplicaBackup)
	case sent == 1:
		policy.OnAttempt(ReplicaInitial)
	default:
		policy.OnAttempt(ReplicaFailover)
	}
}

func (policy *ReadPolicy) FirstReply(ctx context.Context, targets []routing.Target, tracker *health.Tracker, length uint64,
	call func(context.Context, routing.Target) error) (int, error) {
	if err := ValidateTargets(targets); err != nil {
		return 0, err
	}
	policy.Rank(targets, tracker, time.Now())
	_, retries, err := policy.readSequential(ctx, targets, tracker, length, 0, 0, nil, func(ctx context.Context, target routing.Target) (ReadResult, error) {
		return nil, call(ctx, target)
	})
	return retries, err
}

func (policy *ReadPolicy) readSequential(ctx context.Context, targets []routing.Target, tracker *health.Tracker, length uint64,
	seen uint64, sent int, failed error, call func(context.Context, routing.Target) (ReadResult, error)) (ReadResult, int, error) {
	var skipped routing.Target
	skippedCount := 0
	for index, target := range targets {
		if seen&(uint64(1)<<index) != 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, retryCount(sent), err
		}
		request, admitted := tracker.Begin(target.OSDID, health.Read, length, time.Now(), false)
		if !admitted {
			skippedCount++
			if skipped.OSDID == 0 && len(target.Endpoints) != 0 {
				skipped = target
			}
			continue
		}
		sent++
		reply, err := call(ctx, target)
		policy.observeAttempt(sent, false)
		request.Finish(time.Now(), HealthOutcome(ctx, err))
		if err == nil {
			return reply, retryCount(sent), nil
		}
		failed = preferReadError(failed, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, retryCount(sent), err
	}
	if skipped.OSDID != 0 {
		if request, admitted := tracker.Begin(skipped.OSDID, health.Read, length, time.Now(), true); admitted {
			sent++
			reply, err := call(ctx, skipped)
			policy.observeAttempt(sent, false)
			request.Finish(time.Now(), HealthOutcome(ctx, err))
			if err == nil {
				return reply, retryCount(sent), nil
			}
			failed = preferReadError(failed, err)
			skippedCount--
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, retryCount(sent), err
	}
	var wire *status.StatusError
	if skippedCount != 0 && (failed == nil || (errors.As(failed, &wire) && wire.Status == status.StatusNotFound)) {
		failed = &status.StatusError{Status: status.StatusRetryLater}
	}
	return nil, retryCount(sent), failed
}

func retryCount(sent int) int {
	if sent > 0 {
		return sent - 1
	}
	return 0
}

func preferReadError(previous, next error) error {
	var wire *status.StatusError
	if previous == nil || (errors.As(previous, &wire) && wire.Status == status.StatusNotFound) || errors.Is(next, status.ErrCorrupt) {
		return next
	}
	return previous
}

func HealthOutcome(ctx context.Context, err error) health.Outcome {
	if err == nil {
		return health.Success
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) {
		return health.Neutral
	}
	var network net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &network) && network.Timeout()) {
		return health.Timeout
	}
	var wire *status.StatusError
	if errors.As(err, &wire) {
		if wire.Status == status.StatusOSDDown {
			return health.Failure
		}
		return health.Neutral
	}
	if errors.Is(err, transport.ErrConnect) || errors.Is(err, transport.ErrUnknownOutcome) {
		return health.Failure
	}
	return health.Neutral
}

func (policy *ReadPolicy) Rank(targets []routing.Target, tracker *health.Tracker, now time.Time) {
	type candidate struct {
		target routing.Target
		stats  health.Snapshot
		tie    uint64
	}
	var local [3]candidate
	candidates := local[:0]
	salt := atomic.AddUint64(&policy.sequence, 0x9e3779b97f4a7c15)
	for _, target := range targets {
		value := salt ^ uint64(target.OSDID)
		value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
		value = (value ^ (value >> 27)) * 0x94d049bb133111eb
		candidates = append(candidates, candidate{target: target, stats: tracker.Snapshot(target.OSDID, now), tie: value ^ (value >> 31)})
	}
	less := func(left, right candidate) bool {
		if (len(left.target.Endpoints) != 0) != (len(right.target.Endpoints) != 0) {
			return len(left.target.Endpoints) != 0
		}
		if left.stats.ProbeDue != right.stats.ProbeDue {
			return left.stats.ProbeDue
		}
		if left.stats.State != right.stats.State {
			return left.stats.State < right.stats.State
		}
		if left.stats.Inflight != right.stats.Inflight {
			return left.stats.Inflight < right.stats.Inflight
		}
		if left.stats.Bytes != right.stats.Bytes {
			return left.stats.Bytes < right.stats.Bytes
		}
		if left.stats.ReadLatency != right.stats.ReadLatency {
			return left.stats.ReadLatency < right.stats.ReadLatency
		}
		return left.tie < right.tie
	}
	for index := 1; index < len(candidates); index++ {
		for cursor := index; cursor > 0 && less(candidates[cursor], candidates[cursor-1]); cursor-- {
			candidates[cursor], candidates[cursor-1] = candidates[cursor-1], candidates[cursor]
		}
	}
	for index, candidate := range candidates {
		targets[index] = candidate.target
	}
}
