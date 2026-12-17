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

func Execute(ctx context.Context, routes *routing.Client, poolID uint64, placement routing.Placement, attempts int, readOnly bool,
	place func(context.Context) (routing.Placement, error),
	resolve func(context.Context, routing.Placement) (routing.Target, error),
	call func(context.Context, routing.Target) error) (int, error) {
	var retries int
	var refresh bool
	var recovered *routing.Target
	made := 0
	err := transport.Do(ctx, attempts, func(ctx context.Context) error {
		if made > 0 {
			retries++
		}
		made++
		if refresh {
			var err error
			placement, err = place(ctx)
			if err != nil {
				return err
			}
			if placement.Immutable() {
				return status.ErrUnsupported
			}
			refresh = false
		}
		var target routing.Target
		if recovered != nil {
			target, recovered = *recovered, nil
		} else {
			resolved, err := resolve(ctx, placement)
			if err != nil {
				if transport.ShouldRetry(err) {
					routes.Invalidate(poolID)
					refresh = true
				}
				return err
			}
			target = resolved
		}
		err := ClassifyRetry(readOnly, call(ctx, target))
		var next routing.Target
		if next, refresh = RecoverRoute(ctx, routes, poolID, placement, target, err, made < attempts); !refresh && next.Endpoints != nil {
			recovered = &next
		}
		return err
	})
	return retries, err
}

func RecoverRoute(ctx context.Context, routes *routing.Client, poolID uint64, placement routing.Placement,
	target routing.Target, err error, probe bool) (next routing.Target, refresh bool) {
	if !transport.ShouldRetry(err) {
		return next, false
	}
	var wire *status.StatusError
	if errors.As(err, &wire) && wire.Status == status.StatusRetryLater {
		return next, false
	}
	if probe && routing.TryLeaderRecovery(err) {
		if recovered, ok := routes.RecoverLeader(ctx, placement, &target, err); ok {
			return recovered, false
		}
	}
	routes.Invalidate(poolID)
	return next, true
}
