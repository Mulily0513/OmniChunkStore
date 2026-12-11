package datardma

import (
	"errors"

	"omnistorage/sdk/go/internal/transport"
)

var (
	ErrUnavailable = errors.New("RDMA backend unavailable")
	ErrNotSent     = errors.New("RDMA request not sent")
	ErrUnknown     = transport.ErrUnknownOutcome
)
