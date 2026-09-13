package omnistore

import (
	"errors"
	"testing"

	"omnistorage/sdk/go/internal/status"
)

func TestWireErrorMapping(t *testing.T) {
	tests := []struct {
		status uint32
		want   error
	}{
		{status.StatusNotFound, ErrNotFound},
		{status.StatusNotLeader, ErrNotLeader},
		{status.StatusRetryLater, ErrUnavailable},
		{status.StatusInvalidRequest, ErrInvalidArgument},
	}
	for _, tt := range tests {
		err := mapWireError(&status.StatusError{Service: status.ServiceOSD, Opcode: status.OpReadObject, Status: tt.status})
		if !errors.Is(err, tt.want) {
			t.Fatalf("status %d mapped to %v, want %v", tt.status, err, tt.want)
		}
	}
}
