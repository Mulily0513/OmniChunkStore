package omnistore

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

var (
	ErrNotFound        = errors.New("omnistore: chunk not found")
	ErrNotLeader       = errors.New("omnistore: not leader")
	ErrUnavailable     = errors.New("omnistore: unavailable")
	ErrOutOfRange      = errors.New("omnistore: chunk range out of bounds")
	ErrInvalidArgument = errors.New("omnistore: invalid argument")
	ErrUnsupported     = errors.New("omnistore: operation is not supported")
	ErrConflict        = errors.New("omnistore: chunk ID already belongs to different content")
	ErrDeleted         = errors.New("omnistore: chunk ID has been permanently deleted")
	ErrCorrupt         = errors.New("omnistore: chunk checksum or metadata is corrupt")
	ErrUnknownOutcome  = transport.ErrUnknownOutcome
)

func mapWireError(err error) error {
	if err == nil || errors.Is(err, ErrUnknownOutcome) {
		return err
	}
	// Data-plane Protobuf replies are decoded into public SDK errors before
	// reaching this helper. Preserve them instead of wrapping them as a
	// transport failure.
	for _, known := range []error{ErrNotFound, ErrNotLeader, ErrUnavailable, ErrInvalidArgument,
		ErrConflict, ErrDeleted, ErrCorrupt, ErrUnsupported, ErrOutOfRange} {
		if errors.Is(err, known) {
			return err
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, syscall.EEXIST) {
		return fmt.Errorf("%w: %v", ErrConflict, err)
	}
	if errors.Is(err, syscall.ESTALE) {
		return fmt.Errorf("%w: %v", ErrDeleted, err)
	}
	if wire, ok := grpcstatus.FromError(err); ok {
		switch wire.Code() {
		case codes.AlreadyExists:
			return fmt.Errorf("%w: %v", ErrConflict, err)
		case codes.FailedPrecondition:
			return fmt.Errorf("%w: %v", ErrDeleted, err)
		case codes.Canceled:
			return context.Canceled
		case codes.DeadlineExceeded:
			return context.DeadlineExceeded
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
