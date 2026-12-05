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

func TestImmutableDataErrors(t *testing.T) {
	for _, tc := range []struct {
		code int32
		want error
	}{
		{-17, ErrConflict}, {-116, ErrDeleted}, {-95, ErrUnsupported},
		{-84, ErrCorrupt}, {-22, ErrInvalidArgument}, {-2, ErrNotFound},
		{-11, ErrUnavailable}, {-16, ErrUnavailable},
	} {
		if got := mapWireError(dataStateError("put", tc.code)); !errors.Is(got, tc.want) {
			t.Fatalf("code %d: %v, want %v", tc.code, got, tc.want)
		}
	}
}
