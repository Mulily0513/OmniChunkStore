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
	if errors.Is(err, ErrConnect) {
		return true
	}
	var statusErr *status.StatusError
	if errors.As(err, &statusErr) {
		switch statusErr.Status {
		case status.StatusRetryLater, status.StatusNotLeader, status.StatusPGInitializing, status.StatusOSDDown:
			return true
		default:
			return false
		}
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) && (networkErr.Timeout() || networkErr.Temporary())
}

func Do(ctx context.Context, attempts int, operation func(context.Context) error) error {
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
		if err == nil || !ShouldRetry(err) || attempt+1 == attempts {
			return err
		}
		// A PG can report active before its first election has converged, and
		// a leader can change between Resolve and the data request. Give the
		// new leader enough time to be visible through the Monitor/OSD map
		// before resolving and issuing the next attempt.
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
