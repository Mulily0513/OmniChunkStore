package model

import (
	"testing"

	"omnistorage/tests/robustness/history"
)

func TestReplayOffsetWriteCandidates(t *testing.T) {
	fullSeed, overlapSeed, lastSeed := int64(1), int64(2), int64(3)
	full := history.SeededPayload(12, fullSeed)
	overlap := history.SeededPayload(5, overlapSeed)
	last := history.SeededPayload(3, lastSeed)
	reference := append([]byte(nil), full...)
	copy(reference[5:], overlap)
	confirmed := append([]byte(nil), full...)
	copy(confirmed[7:], last)
	uncertain := append([]byte(nil), reference...)
	copy(uncertain[7:], last)
	ops := []history.Operation{
		{ID: "begin", ObjectID: "obj", Type: "write", Size: len(full), SHA256: payloadDigest(full), PayloadSeed: &fullSeed, Status: history.Success, StartedAt: 1, FinishedAt: 2},
		{ID: "unknown", ObjectID: "obj", Type: "write", Offset: 5, Size: len(overlap), SHA256: payloadDigest(overlap), PayloadSeed: &overlapSeed, Status: history.Unknown, StartedAt: 3, FinishedAt: 4},
		{ID: "overwrite", ObjectID: "obj", Type: "write", Offset: 7, Size: len(last), SHA256: payloadDigest(last), PayloadSeed: &lastSeed, Status: history.Success, StartedAt: 5, FinishedAt: 6},
		{ID: "range", ObjectID: "obj", Type: "read", Offset: 4, Size: 8, SHA256: payloadDigest(uncertain[4:]), Status: history.Success, StartedAt: 7, FinishedAt: 8},
	}
	objects, err := BuildExpected(ops)
	if err != nil {
		t.Fatal(err)
	}
	obj := objects["obj"]
	if obj.MayBeAbsent || len(obj.Candidates) != 2 || obj.Candidates[payloadDigest(confirmed)] != 12 || obj.Candidates[payloadDigest(uncertain)] != 12 {
		t.Fatalf("invalid final state: %+v", obj)
	}
	for _, invalid := range []struct {
		name   string
		change func([]history.Operation)
	}{
		{"rejected content", func(ops []history.Operation) { ops[1].Status = history.Rejected }},
		{"previous version after acknowledged overlap", func(ops []history.Operation) { ops[3].SHA256 = payloadDigest(reference[4:]) }},
		{"gapped write", func(ops []history.Operation) { ops[2].Offset = 13 }},
		{"bad payload digest", func(ops []history.Operation) { ops[1].SHA256 = payloadDigest(last) }},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			bad := append([]history.Operation(nil), ops...)
			invalid.change(bad)
			if _, err := BuildExpected(bad); err == nil {
				t.Fatal("accepted impossible offset history")
			}
		})
	}
}

func TestReplaySeededDelete(t *testing.T) {
	seed := int64(1)
	payload := history.SeededPayload(12, seed)
	digest := payloadDigest(payload)
	for _, test := range []struct {
		status string
		absent bool
		copies int
	}{
		{history.Success, true, 0},
		{history.Unknown, true, 1},
		{history.Rejected, false, 1},
	} {
		t.Run(test.status, func(t *testing.T) {
			objects, err := BuildExpected([]history.Operation{
				{ID: "write", ObjectID: "obj", Type: "write", Size: len(payload), SHA256: digest, PayloadSeed: &seed, Status: history.Success, StartedAt: 1, FinishedAt: 2},
				{ID: "delete", ObjectID: "obj", Type: "delete", Status: test.status, StartedAt: 3, FinishedAt: 4},
			})
			if err != nil {
				t.Fatal(err)
			}
			obj := objects["obj"]
			if obj.MayBeAbsent != test.absent || len(obj.Candidates) != test.copies {
				t.Fatalf("unexpected final state: %+v", obj)
			}
		})
	}
}
