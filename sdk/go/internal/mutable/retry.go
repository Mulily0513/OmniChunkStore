package mutable

import (
	"context"
	"errors"
	"fmt"

	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

func ClassifyRetry(readOnly bool, err error) error {
	if readOnly && errors.Is(err, transport.ErrUnknownOutcome) {
		return fmt.Errorf("%w: %v", transport.ErrConnect, err)
	}
	return err
}

// Transient object or PG busy responses do not disqualify the Raft leader.
func ShouldExcludeOSD(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var wireError *status.StatusError
	if errors.As(err, &wireError) {
		return wireError.Status == status.StatusNotLeader || wireError.Status == status.StatusOSDDown
	}
	return transport.ShouldRetry(err)
}

func Execute(ctx context.Context, routes *routing.Client, poolID uint64, placement routing.Placement, attempts int, readOnly bool,
	place func(context.Context) (routing.Placement, error),
	resolve func(context.Context, routing.Placement, map[int32]struct{}) (routing.Target, error),
	call func(context.Context, routing.Target) error) (int, error) {
	var retries int
	first := true
	excluded := make(map[int32]struct{})
	err := transport.Do(ctx, attempts, func(ctx context.Context) error {
		if !first {
			retries++
			var err error
			placement, err = place(ctx)
			if err != nil {
				return err
			}
			if placement.Immutable() {
				return status.ErrUnsupported
			}
		}
		first = false
		target, err := resolve(ctx, placement, excluded)
		if err != nil {
			return err
		}
		err = ClassifyRetry(readOnly, call(ctx, target))
		if transport.ShouldRetry(err) {
			routes.Invalidate(poolID)
		}
		if target.OSDID > 0 && ShouldExcludeOSD(err) {
			excluded[target.OSDID] = struct{}{}
		}
		return err
	})
	return retries, err
}
