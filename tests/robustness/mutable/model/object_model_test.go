package model

import (
	"omnistorage/tests/robustness/history"
	"testing"
)

func TestBuildExpectedIgnoresUnknownWrites(t *testing.T) {
	got := BuildExpected([]history.Operation{
		{ID: "ok", Type: "write", ObjectID: "a", Size: 4, SHA256: "good", StartedAt: 2, FinishedAt: 2, Status: "success"},
		{ID: "unknown", Type: "write", ObjectID: "a", Size: 3, SHA256: "bad", StartedAt: 3, FinishedAt: 3, Status: "error"},
	})
	if got["a"].SHA256 != "good" || got["a"].Size != 4 {
		t.Fatalf("unexpected model: %+v", got)
	}
	if got["a"].Candidates["good"] != 4 || got["a"].Candidates["bad"] != 3 {
		t.Fatalf("unknown write was not retained as a candidate: %+v", got["a"].Candidates)
	}
}

func TestBuildExpectedDropsOlderUnknownWritesAfterAcknowledgement(t *testing.T) {
	got := BuildExpected([]history.Operation{
		{ID: "unknown", Type: "write", ObjectID: "a", Size: 3, SHA256: "old", StartedAt: 1, FinishedAt: 1, Status: "error"},
		{ID: "ok", Type: "write", ObjectID: "a", Size: 4, SHA256: "new", StartedAt: 2, FinishedAt: 2, Status: "success"},
	})
	if _, ok := got["a"].Candidates["old"]; ok {
		t.Fatalf("older unknown write remained after acknowledgement: %+v", got["a"].Candidates)
	}
	if got["a"].Candidates["new"] != 4 {
		t.Fatalf("acknowledged write missing: %+v", got["a"].Candidates)
	}
}
