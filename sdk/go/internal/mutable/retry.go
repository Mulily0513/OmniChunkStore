package mutable

import (
	"context"
	"errors"
	"fmt"

	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

func ClassifyRetry(readOnly bool, err error) error {
	if readOnly && errors.Is(err, transport.ErrUnknownOutcome) {
		return fmt.Errorf("%w: %v", transport.ErrConnect, err)
	}
	return err
}

// A transient object/PG busy response does not invalidate its Primary.
// Exclude only stale routing or retryable transport failures, not every
// retryable application status (which can otherwise blacklist a fixed Primary).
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
