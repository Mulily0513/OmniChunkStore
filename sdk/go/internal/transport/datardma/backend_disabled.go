//go:build !omnistore_rdma || !cgo || !linux
// +build !omnistore_rdma !cgo !linux

package datardma

import (
	"time"

	"omnistorage/sdk/go/internal/transport"
)

func New(time.Duration) (transport.Backend, error) {
	return nil, ErrUnavailable
}

func NewWithSlots(time.Duration, int) (transport.Backend, error) {
	return nil, ErrUnavailable
}
