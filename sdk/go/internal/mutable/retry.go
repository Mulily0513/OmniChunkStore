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
	first := true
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
		target, err := resolve(ctx, placement)
		if err == nil {
			err = ClassifyRetry(readOnly, call(ctx, target))
		}
		if transport.ShouldRetry(err) {
			routes.Invalidate(poolID)
		}
		return err
	})
	return retries, err
}
