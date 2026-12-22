package immutable

import (
	"context"
	"errors"
	"fmt"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

type NativeCall func(context.Context, routing.Target, *datapb.NativeChunkRequest) error

func NativeRequest(target routing.Target, chunkID uint64, op datapb.NativeChunkRequest_Operation) *datapb.NativeChunkRequest {
	return &datapb.NativeChunkRequest{PoolId: target.PoolID, PgId: target.PGID,
		ChunkId: chunkID, Epoch: Epoch, TargetOsd: target.OSDID, Operation: op}
}

func ReplicateNative(ctx context.Context, targets []routing.Target, call func(context.Context, routing.Target) error) error {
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
		if err == nil {
			continue
		}
		if failed == nil || (RetryNative(failed) && (!RetryNative(err) || RefreshNativeRoute(err))) {
			failed = err
		}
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

func WriteOnce(ctx context.Context, payload []byte, attempts int, next func(context.Context) (uint64, error),
	place func(context.Context, uint64) ([]routing.Target, error), send NativeCall,
	observeChecksum func(func()), abandoned func(error)) (uint64, int, error) {
	if len(payload) > maxChunkSize {
		return 0, 0, fmt.Errorf("immutable payload exceeds %d bytes", maxChunkSize)
	}
	var crc []byte
	observeChecksum(func() { crc = checksums(payload) })
	var id uint64
	made := 0
	err := transport.DoWithPolicy(ctx, attempts, RetryNative, func(ctx context.Context) error {
		made++
		var err error
		id, err = next(ctx)
		if err != nil {
			return err
		}
		targets, err := place(ctx, id)
		if err == nil {
			err = ReplicateNative(ctx, targets, func(ctx context.Context, target routing.Target) error {
				request := NativeRequest(target, id, datapb.NativeChunkRequest_PUT)
				request.Data, request.Crc32CLe = payload, crc
				return send(ctx, target, request)
			})
		}
		if err != nil {
			abandoned(err)
		}
		return err
	})
	if err != nil {
		id = 0
	}
	if made > 0 {
		made--
	}
	return id, made, err
}
