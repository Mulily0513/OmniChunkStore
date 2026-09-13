package omnistore

import (
	"errors"
	"fmt"

	"omnistorage/sdk/go/internal/status"
)

var (
	ErrNotFound        = errors.New("omnistore: chunk not found")
	ErrNotLeader       = errors.New("omnistore: not leader")
	ErrUnavailable     = errors.New("omnistore: unavailable")
	ErrOutOfRange      = errors.New("omnistore: chunk range out of bounds")
	ErrInvalidArgument = errors.New("omnistore: invalid argument")
	ErrUnsupported     = errors.New("omnistore: operation is not supported")
)

func mapWireError(err error) error {
	if err == nil {
		return nil
	}
	// Data-plane Protobuf replies are decoded into public SDK errors before
	// reaching this helper. Preserve them instead of wrapping them as a
	// transport failure.
	for _, known := range []error{ErrNotFound, ErrNotLeader, ErrUnavailable, ErrInvalidArgument} {
		if errors.Is(err, known) {
			return err
		}
	}
	var statusErr *status.StatusError
	if !errors.As(err, &statusErr) {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	switch statusErr.Status {
	case status.StatusNotFound:
		return fmt.Errorf("%w: %v", ErrNotFound, err)
	case status.StatusNotLeader:
		return fmt.Errorf("%w: %v", ErrNotLeader, err)
	case status.StatusRetryLater, status.StatusPGInitializing, status.StatusOSDDown:
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	case status.StatusInvalidRequest:
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	default:
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
}
