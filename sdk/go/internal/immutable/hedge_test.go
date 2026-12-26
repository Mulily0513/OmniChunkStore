package immutable

import (
	"context"
	"errors"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/routing"
)

type testReadLease struct {
	closed chan struct{}
}

func (lease *testReadLease) Close() { close(lease.closed) }

func hedgeTargets(tracker *health.Tracker) []routing.Target {
	targets := make([]routing.Target, 3)
	now := time.Now()
	for index := range targets {
		id := int32(index + 1)
		targets[index] = routing.Target{OSDID: id, Immutable: true, Endpoints: []routing.Endpoint{{Address: "localhost", Port: 1, Transport: routing.TransportTCP}}}
		started := now.Add(-time.Duration(id) * time.Millisecond)
		request, _ := tracker.Begin(id, health.Read, 0, started, false)
		request.Finish(now, health.Success)
	}
	return targets
}

func TestHedgeReturnsWinnerWhileCanceledPrimaryDrains(t *testing.T) {
	var tracker health.Tracker
	targets := hedgeTargets(&tracker)
	policy := NewReadPolicy()
	launched, won := 0, 0
	budget := HedgeBudget{Delay: time.Millisecond, Limit: 1, PerOSD: 1,
		OnLaunch: func() { launched++ }, OnWin: func() { won++ }}
	if !budget.Admit() {
		t.Fatal("budget did not admit read")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	late := &testReadLease{make(chan struct{})}
	winner := &testReadLease{make(chan struct{})}
	drain := make(chan struct{})
	defer budget.Wait()
	defer close(drain)
	result, retries, err := HedgedReply(ctx, &policy, targets, &tracker, 4096, &budget, func(ctx context.Context, target routing.Target) (ReadResult, error) {
		switch target.OSDID {
		case 1:
			<-ctx.Done()
			<-drain
			return late, nil
		case 2:
			return winner, nil
		default:
			return nil, errors.New("unexpected third attempt")
		}
	})
	if err != nil || result != winner || retries != 1 {
		t.Fatalf("result=%v retries=%d err=%v", result, retries, err)
	}
	if launched != 1 || won != 1 {
		t.Fatalf("unexpected backup counts: launched=%d won=%d", launched, won)
	}
	if budget.Admit() {
		t.Error("read budget released before delayed primary completed")
	}
	select {
	case <-winner.closed:
		t.Fatal("closed the winning lease before handing it over")
	default:
		winner.Close()
	}
	t.Cleanup(func() {
		select {
		case <-late.closed:
		default:
			t.Error("did not release late losing lease")
		}
	})
}

func TestHedgeCancellationReleasesBothResults(t *testing.T) {
	var tracker health.Tracker
	targets := hedgeTargets(&tracker)
	policy := NewReadPolicy()
	launched, won := 0, 0
	budget := HedgeBudget{Delay: time.Millisecond, Limit: 1, PerOSD: 1,
		OnLaunch: func() { launched++ }, OnWin: func() { won++ }}
	if !budget.Admit() {
		t.Fatal("budget did not admit read")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	leases := []*testReadLease{{make(chan struct{})}, {make(chan struct{})}}
	result, retries, err := HedgedReply(ctx, &policy, targets, &tracker, 4096, &budget, func(ctx context.Context, target routing.Target) (ReadResult, error) {
		if target.OSDID == 2 {
			cancel()
		}
		<-ctx.Done()
		return leases[target.OSDID-1], nil
	})
	if result != nil || retries != 1 || !errors.Is(err, context.Canceled) {
		t.Errorf("result=%v retries=%d err=%v", result, retries, err)
	}
	if launched != 1 || won != 0 {
		t.Fatalf("unexpected canceled backup counts: launched=%d won=%d", launched, won)
	}
	budget.Wait()
	for _, lease := range leases {
		select {
		case <-lease.closed:
		default:
			t.Error("did not release canceled lease")
		}
	}
}
