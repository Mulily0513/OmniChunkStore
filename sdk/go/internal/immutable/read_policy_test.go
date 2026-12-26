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

func TestReadPolicyUsesLowerLoadAndBreaksTies(t *testing.T) {
	var tracker health.Tracker
	now := time.Now()
	policy := NewReadPolicy()
	endpoint := []routing.Endpoint{{Address: "localhost", Port: 1, Transport: routing.TransportTCP}}
	targets := []routing.Target{{OSDID: 1, Endpoints: endpoint}, {OSDID: 2, Endpoints: endpoint}, {OSDID: 3, Endpoints: endpoint}}
	busy, _ := tracker.Begin(1, health.Read, 4096, now, false)
	policy.Rank(targets, &tracker, now)
	if targets[2].OSDID != 1 {
		t.Fatalf("busy target is not last: %+v", targets)
	}
	busy.Finish(now, health.Neutral)
	first := make(map[int32]bool)
	for range [100]struct{}{} {
		policy.Rank(targets, &tracker, now)
		first[targets[0].OSDID] = true
	}
	if len(first) != 3 {
		t.Fatalf("tied targets did not rotate: %+v", first)
	}
}

func TestReadPolicyAllIsolatedIsNotGlobalNotFound(t *testing.T) {
	var tracker health.Tracker
	now := time.Now()
	policy := NewReadPolicy()
	targets := make([]routing.Target, 3)
	for index := range targets {
		id := int32(index + 1)
		targets[index] = routing.Target{OSDID: id, Immutable: true, Endpoints: []routing.Endpoint{{Address: "localhost", Port: 1, Transport: routing.TransportTCP}}}
		for failure := 0; failure < 3; failure++ {
			request, _ := tracker.Begin(id, health.Read, 0, now, true)
			request.Finish(now, health.Failure)
		}
	}
	calls := 0
	_, err := policy.FirstReply(context.Background(), targets, &tracker, 0, func(context.Context, routing.Target) error {
		calls++
		return &status.StatusError{Status: status.StatusNotFound}
	})
	var wire *status.StatusError
	if calls != 1 || !errors.As(err, &wire) || wire.Status != status.StatusRetryLater {
		t.Fatalf("calls=%d, err=%v", calls, err)
	}
}

func TestReadPolicyErrorClassification(t *testing.T) {
	for _, test := range []struct {
		err  error
		want health.Outcome
	}{
		{nil, health.Success}, {context.Canceled, health.Neutral}, {context.DeadlineExceeded, health.Timeout},
		{status.ErrCorrupt, health.Neutral}, {transport.ErrNoEndpoint, health.Neutral}, {transport.ErrConnect, health.Failure},
		{&status.StatusError{Status: status.StatusPGRouteMiss}, health.Neutral},
		{&status.StatusError{Status: status.StatusOSDDown}, health.Failure},
	} {
		if got := HealthOutcome(context.Background(), test.err); got != test.want {
			t.Fatalf("%v: got %v, want %v", test.err, got, test.want)
		}
	}
}

func TestReadPolicyDoesNotPenalizeExpiredCaller(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	if got := HealthOutcome(ctx, context.DeadlineExceeded); got != health.Neutral {
		t.Fatalf("caller deadline changed OSD health: %v", got)
	}
}
