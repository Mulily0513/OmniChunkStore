package transport

import (
	"context"
	"errors"
	"net"
	"time"

	"omnistorage/sdk/go/internal/status"
)

func ShouldRetry(err error) bool {
	if err == nil || errors.Is(err, ErrUnknownOutcome) {
		return false
	}
	if errors.Is(err, ErrConnect) || errors.Is(err, ErrNoEndpoint) {
		return true
	}
	var statusErr *status.StatusError
	if errors.As(err, &statusErr) {
		switch statusErr.Status {
		case status.StatusRetryLater, status.StatusNotLeader, status.StatusPGInitializing, status.StatusOSDDown, status.StatusPGRouteMiss:
			return true
		default:
			return false
		}
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) && (networkErr.Timeout() || networkErr.Temporary())
}

func Do(ctx context.Context, attempts int, operation func(context.Context) error) error {
	return DoWithPolicy(ctx, attempts, ShouldRetry, operation)
}

func DoWithPolicy(ctx context.Context, attempts int, shouldRetry func(error) bool, operation func(context.Context) error) error {
	if attempts < 1 {
		attempts = 1
	}
	var err error
	for attempt := 0; attempt < attempts; attempt++ {
		if ctx == nil {
			ctx = context.Background()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		err = operation(ctx)
		if err == nil || !shouldRetry(err) || attempt+1 == attempts {
			return err
		}
		backoff := 100 * time.Millisecond
		if shift := attempt; shift < 4 {
			backoff <<= shift
		} else {
			backoff = time.Second
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}
