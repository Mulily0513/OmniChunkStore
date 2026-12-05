package model

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"omnistorage/tests/robustness/history"
)

func put(id, status string, at int64, data string) history.Operation {
	sum := sha256.Sum256([]byte(data))
	return history.Operation{ID: id, ObjectID: id, Type: "put", Status: status, StartedAt: at,
		Size: len(data), Data: []byte(data), SHA256: hex.EncodeToString(sum[:])}
}

func TestIdempotentAndUnknownPuts(t *testing.T) {
	first := put("a", "success", 1, "same")
	retry := put("a", "unknown", 2, "same")
	got, err := BuildExpected([]history.Operation{retry, first, put("b", "unknown", 3, "pending")})
	if err != nil {
		t.Fatal(err)
	}
	if !got["a"].Required || got["a"].Deleted || got["b"].Required {
		t.Fatalf("wrong model: %+v", got)
	}
}

func TestRejectedConflictIsNotCandidate(t *testing.T) {
	got, err := BuildExpected([]history.Operation{
		put("a", "success", 1, "original"),
		{Type: "put-conflict", ObjectID: "a", Status: "conflict", SHA256: "different", StartedAt: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(got["a"].Data) != "original" {
		t.Fatalf("conflict changed value: %+v", got["a"])
	}
}

func TestDeletionAndUnknownDeletion(t *testing.T) {
	for _, status := range []string{"success", "unknown"} {
		got, err := BuildExpected([]history.Operation{
			put("a", "success", 1, "original"),
			{Type: "delete", ObjectID: "a", Status: status, StartedAt: 2},
		})
		if err != nil {
			t.Fatal(err)
		}
		if got["a"].Deleted != (status == "success") || got["a"].MayBeDeleted != (status == "unknown") {
			t.Fatalf("wrong deletion model: %+v", got["a"])
		}
	}
}

func TestRejectDifferentSuccessfulValues(t *testing.T) {
	_, err := BuildExpected([]history.Operation{put("a", "success", 1, "first"), put("a", "success", 2, "second")})
	if err == nil {
		t.Fatal("accepted two values for one immutable ID")
	}
}

func TestRejectResurrection(t *testing.T) {
	_, err := BuildExpected([]history.Operation{
		put("a", "success", 1, "original"),
		{Type: "delete", ObjectID: "a", Status: "success", StartedAt: 2},
		put("a", "success", 3, "original"),
	})
	if err == nil {
		t.Fatal("accepted reuse of deleted ID")
	}
}

func TestRejectInvalidHistory(t *testing.T) {
	badPayload := put("a", "success", 1, "data")
	badPayload.SHA256 = "bad"
	wrongRead := history.Operation{Type: "read", ObjectID: "a", Status: "success", Size: 4, SHA256: "bad", StartedAt: 2}
	for _, ops := range [][]history.Operation{
		{put("a", "unknown", 1, "data")},
		{badPayload},
		{put("a", "success", 1, "data"), wrongRead},
		{put("a", "success", 1, "data"), {Type: "put-conflict", Status: "success", StartedAt: 2}},
		{put("a", "success", 1, "data"), {Type: "read", Status: "mismatch", StartedAt: 2}},
		{put("a", "success", 1, "data"), {Type: "write", Status: "success", StartedAt: 2}},
	} {
		if _, err := BuildExpected(ops); err == nil {
			t.Fatalf("accepted invalid history: %+v", ops)
		}
	}
}
