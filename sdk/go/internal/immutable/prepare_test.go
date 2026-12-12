package immutable

import (
	"context"
	"fmt"
	"syscall"
	"testing"

	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

func TestCanVerifyAfterPrepare(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{"connect", transport.ErrConnect, true},
		{"no endpoint", transport.ErrNoEndpoint, true},
		{"not sent", datardma.ErrNotSent, true},
		{"OSD retry", &status.StatusError{Service: status.ServiceOSD, Status: status.StatusRetryLater}, true},
		{"unknown even with connect cause", &transport.UnknownOutcomeError{Cause: transport.ErrConnect}, false},
		{"conflict", syscall.EEXIST, false},
		{"stale", syscall.ESTALE, false},
		{"cancelled", context.Canceled, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := canVerifyAfterPrepare(fmt.Errorf("prepare replica: %w", test.err)); got != test.want {
				t.Fatalf("canVerifyAfterPrepare = %t, want %t", got, test.want)
			}
		})
	}
}
