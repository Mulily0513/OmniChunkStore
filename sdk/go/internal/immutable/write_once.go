package immutable

import (
	"context"
	"errors"
	"fmt"

	"omnistorage/sdk/go/internal/ec"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

type NativeCall func(context.Context, routing.Target, *datapb.NativeChunkRequest) error

type AbandonedID struct {
	PoolID      uint64
	ChunkID     uint64
	Err         error
	MayHaveData bool
	IDConflict  bool
}

func NativeRequest(target routing.Target, chunkID uint64, op datapb.NativeChunkRequest_Operation) *datapb.NativeChunkRequest {
	request := &datapb.NativeChunkRequest{PoolId: target.PoolID, PgId: target.PGID,
		ChunkId: chunkID, Epoch: target.Epoch(), TargetOsd: target.OSDID, Operation: op}
	if target.Erasure.Supported() && (op == datapb.NativeChunkRequest_READ || op == datapb.NativeChunkRequest_STAT ||
		op == datapb.NativeChunkRequest_DELETE || op == datapb.NativeChunkRequest_RECLAIM) {
		request.EcAccessVersion = ec.LayoutVersion
	}
	return request
}

func ReplicateNative(ctx context.Context, targets []routing.Target, call func(context.Context, routing.Target) error) error {
	return replicateNative(ctx, targets, call, nil)
}

func replicateNative(ctx context.Context, targets []routing.Target, call func(context.Context, routing.Target) error, abandoned *AbandonedID) error {
	if err := ValidateTargets(targets); err != nil {
		return err
	}
	done := make(chan error, len(targets))
	for _, target := range targets {
		go func(target routing.Target) { done <- call(ctx, target) }(target)
	}
	var failed error
	for range targets {
		err := <-done
		failed = replicaOutcome(failed, err, abandoned)
	}
	return failed
}

func replicaOutcome(failed, err error, abandoned *AbandonedID) error {
	if abandoned != nil {
		if errors.Is(err, transport.ErrUnknownOutcome) ||
			(!errors.Is(err, transport.ErrConnect) && !errors.Is(err, transport.ErrNoEndpoint) && !errors.Is(err, datardma.ErrNotSent)) {
			abandoned.MayHaveData = true
		}
		if errors.Is(err, status.ErrConflict) || errors.Is(err, status.ErrDeleted) {
			abandoned.IDConflict = true
			return err
		}
	}
	if err != nil && (failed == nil || (RetryNative(failed) && (!RetryNative(err) || RefreshNativeRoute(err)))) {
		return err
	}
	return failed
}

func RetryNative(err error) bool {
	return transport.ShouldRetry(err) || errors.Is(err, transport.ErrUnknownOutcome) ||
		errors.Is(err, datardma.ErrNotSent) || errors.Is(err, context.DeadlineExceeded)
}

func RefreshNativeRoute(err error) bool {
	if errors.Is(err, transport.ErrUnknownOutcome) {
		return false
	}
	if errors.Is(err, transport.ErrNoEndpoint) {
		return true
	}
	var wire *status.StatusError
	if !errors.As(err, &wire) {
		return false
	}
	return wire.Status == status.StatusPGRouteMiss || wire.Status == status.StatusOSDDown ||
		wire.Status == status.StatusNotLeader
}

func WriteOnce(ctx context.Context, poolID uint64, payload []byte, attempts int, next func(context.Context) (uint64, error),
	place func(context.Context, uint64) ([]routing.Target, error),
	register func(context.Context, uint64, []routing.Target) error, send NativeCall,
	observeChecksum func(func()), abandoned func(AbandonedID), observeEncode CodingObserver) (uint64, int, error) {
	if len(payload) > maxChunkSize {
		return 0, 0, fmt.Errorf("immutable payload exceeds %d bytes", maxChunkSize)
	}
	if ctx != nil && ctx.Err() != nil {
		return 0, 0, ctx.Err()
	}
	var crc []byte
	checksum := func() []byte {
		if crc == nil {
			observeChecksum(func() { crc = checksums(payload) })
		}
		return crc
	}
	var id uint64
	made := 0
	registrationFailed := false
	uncertain := false
	err := transport.DoWithPolicy(ctx, attempts, func(err error) bool {
		return !registrationFailed && RetryNative(err)
	}, func(ctx context.Context) error {
		made++
		var err error
		id, err = next(ctx)
		if err != nil {
			return err
		}
		outcome := AbandonedID{PoolID: poolID, ChunkID: id}
		targets, err := place(ctx, id)
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			err = ValidateTargets(targets)
			if err == nil && register != nil {
				if err := register(ctx, id, targets); err != nil {
					registrationFailed = true
					return fmt.Errorf("register native write attempt %d: %w", id, err)
				}
			}
		}
		if err == nil {
			err = ctx.Err()
		}
		if err == nil && targets[0].Erasure.Supported() {
			err = WriteErasure(ctx, targets[0].Erasure, targets, id, payload, send, &outcome, observeEncode)
		} else if err == nil && targets[0].ImmutableWriteAcks == 2 && targets[0].ImmutableCopies == 3 {
			err = writeQuorum(ctx, targets, id, payload, checksum(), send, &outcome)
		} else if err == nil {
			replicaCRC := checksum()
			err = replicateNative(ctx, targets, func(ctx context.Context, target routing.Target) error {
				request := NativeRequest(target, id, datapb.NativeChunkRequest_PUT)
				request.Data, request.Crc32CLe = payload, replicaCRC
				return send(ctx, target, request)
			}, &outcome)
		}
		if err != nil {
			if outcome.MayHaveData {
				err = uncertainWriteError(err)
				uncertain = uncertain || errors.Is(err, transport.ErrUnknownOutcome)
			}
			outcome.Err = err
			abandoned(outcome)
		}
		return err
	})
	if err != nil {
		id = 0
		if uncertain {
			err = uncertainWriteError(err)
		}
	}
	if made > 0 {
		made--
	}
	return id, made, err
}

func uncertainWriteError(err error) error {
	if !errors.Is(err, transport.ErrUnknownOutcome) &&
		(errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		return &transport.UnknownOutcomeError{Cause: err}
	}
	return err
}
