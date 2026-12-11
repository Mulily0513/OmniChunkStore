package datardma

import "errors"

var (
	ErrUnavailable = errors.New("RDMA backend unavailable")
	ErrNotSent     = errors.New("RDMA request not sent")
	ErrUnknown     = errors.New("RDMA request outcome unknown")
)
