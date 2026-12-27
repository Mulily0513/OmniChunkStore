package health

import (
	"testing"
	"time"
)

func TestTrackerIsolationAndRecovery(t *testing.T) {
	var tracker Tracker
	now := time.Unix(10, 0)
	for index := 0; index < failureLimit; index++ {
		request, admitted := tracker.Begin(7, Read, 4096, now, false)
		if !admitted {
			t.Fatal("isolated before failure threshold")
		}
		request.Finish(now, Timeout)
	}
	isolated := tracker.Snapshot(7, now)
	if isolated.State != Isolated || isolated.Timeouts != failureLimit || isolated.Bytes != 0 {
		t.Fatalf("unexpected isolated stats: %+v", isolated)
	}
	if _, admitted := tracker.Begin(7, Read, 0, now, false); admitted {
		t.Fatal("admitted during cooldown")
	}
	fallback, admitted := tracker.Begin(7, Read, 0, now, true)
	if !admitted {
		t.Fatal("did not admit fallback during cooldown")
	}
	if _, admitted := tracker.Begin(7, Read, 0, now, true); admitted {
		t.Fatal("admitted concurrent fallback")
	}
	fallback.Finish(now, Neutral)
	now = now.Add(cooldown)
	if !tracker.Snapshot(7, now).ProbeDue {
		t.Fatal("cooled node was not marked probe eligible")
	}
	probe, admitted := tracker.Begin(7, Read, 8192, now, false)
	if !admitted || !probe.probe {
		t.Fatal("probe not admitted after cooldown")
	}
	if _, admitted := tracker.Begin(7, Read, 0, now, false); admitted {
		t.Fatal("admitted a second probe")
	}
	probe.Finish(now.Add(time.Millisecond), Success)
	stats := tracker.Snapshot(7, now)
	if stats.State != Healthy || stats.Failures != 0 || stats.Inflight != 0 || stats.ReadLatency != time.Millisecond {
		t.Fatalf("unexpected recovered stats: %+v", stats)
	}
	tracker.sweep(now.Add(2 * retention))
	if stats := tracker.Snapshot(7, now); !stats.LastSuccess.IsZero() {
		t.Fatalf("inactive state not collected: %+v", stats)
	}
}

func TestRequiredFragmentReadsAreTrackedWhileProbeInFlight(t *testing.T) {
	var tracker Tracker
	now := time.Now()
	for attempt := 0; attempt < failureLimit; attempt++ {
		tracker.BeginRequired(7, Read, 0, now).Finish(now, Failure)
	}
	now = now.Add(cooldown)
	probe := tracker.BeginRequired(7, Read, 256, now)
	fragment := tracker.BeginRequired(7, Read, 512, now)
	if stats := tracker.Snapshot(7, now); stats.State != Probing || stats.Inflight != 2 || stats.Bytes != 768 {
		t.Fatalf("required reads not tracked: %+v", stats)
	}
	if _, admitted := tracker.Begin(7, Read, 0, now, true); admitted {
		t.Fatal("required read bypass enabled discretionary probes")
	}
	now = now.Add(time.Millisecond)
	fragment.Finish(now, Success)
	if stats := tracker.Snapshot(7, now); stats.State != Probing || stats.Inflight != 1 || stats.Bytes != 256 {
		t.Fatalf("non-probe completion changed probe state: %+v", stats)
	}
	probe.Finish(now, Success)
	if stats := tracker.Snapshot(7, now); stats.State != Healthy || stats.Inflight != 0 || stats.Bytes != 0 {
		t.Fatalf("required reads did not drain: %+v", stats)
	}
}

func TestTrackerDoesNotPenalizeCanceledWork(t *testing.T) {
	var tracker Tracker
	now := time.Now()
	request, _ := tracker.Begin(1, Write, 1024, now, true)
	if stats := tracker.Snapshot(1, now); stats.Inflight != 1 || stats.Bytes != 1024 {
		t.Fatalf("unexpected in-flight stats: %+v", stats)
	}
	request.Finish(now, Neutral)
	if stats := tracker.Snapshot(1, now); stats != (Snapshot{}) {
		t.Fatalf("canceled request changed health: %+v", stats)
	}
}
