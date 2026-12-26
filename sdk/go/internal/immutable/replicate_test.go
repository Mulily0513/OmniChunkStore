package immutable

import (
	"context"
	"errors"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

func TestRejectDuplicateReplica(t *testing.T) {
	targets := []routing.Target{{OSDID: 1, Immutable: true}, {OSDID: 2, Immutable: true}, {OSDID: 2, Immutable: true}}
	if err := ValidateTargets(targets); err == nil {
		t.Fatal("accepted duplicate replica IDs")
	}
}

func TestFirstReplyDistinguishesAbsenceFromReplicaFailure(t *testing.T) {
	targets := []routing.Target{{OSDID: 1, Immutable: true}, {OSDID: 2, Immutable: true}, {OSDID: 3, Immutable: true}}
	missing := &status.StatusError{Status: status.StatusNotFound}
	for _, test := range []struct {
		name  string
		errs  [3]error
		want  error
		tries int
	}{
		{"absent everywhere", [3]error{missing, missing, missing}, missing, 2},
		{"absent and unreachable", [3]error{missing, transport.ErrNoEndpoint, missing}, transport.ErrNoEndpoint, 2},
		{"corrupt and unreachable", [3]error{transport.ErrNoEndpoint, status.ErrCorrupt, missing}, status.ErrCorrupt, 2},
		{"all corrupt", [3]error{status.ErrCorrupt, status.ErrCorrupt, status.ErrCorrupt}, status.ErrCorrupt, 2},
		{"backup succeeds", [3]error{missing, nil, transport.ErrNoEndpoint}, nil, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var tracker health.Tracker
			for _, target := range targets {
				start := time.Now()
				request, _ := tracker.Begin(target.OSDID, health.Read, 0, start, false)
				request.Finish(start.Add(time.Duration(target.OSDID)*time.Millisecond), health.Success)
			}
			policy := NewReadPolicy()
			count, err := policy.FirstReply(context.Background(), append([]routing.Target(nil), targets...), &tracker, 0, func(_ context.Context, target routing.Target) error {
				return test.errs[target.OSDID-1]
			})
			if count != test.tries || !errors.Is(err, test.want) {
				t.Fatalf("fallback retries=%d, error=%v; want %d, %v", count, err, test.tries, test.want)
			}
		})
	}
}
