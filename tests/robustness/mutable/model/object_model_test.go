package model

import (
	"reflect"
	"testing"

	"omnistorage/tests/robustness/history"
)

func operation(kind, status, digest string, at int64) history.Operation {
	return history.Operation{ID: digest, Type: kind, ObjectID: "a", Size: 4, SHA256: digest,
		StartedAt: at, FinishedAt: at + 1, Status: status}
}

func TestExpectedTransitions(t *testing.T) {
	ack := operation("write", history.Success, "ack", 2)
	unknown := operation("write", history.Unknown, "maybe", 4)
	rejected := operation("write", history.Rejected, "never", 6)
	newAck := operation("write", history.Success, "latest", 8)
	deleteAck := operation("delete", history.Success, "delete", 10)
	deleteUnknown := operation("delete", history.Unknown, "delete", 10)
	anchor := ack
	anchor.ObjectID = "anchor"
	for _, test := range []struct {
		name   string
		ops    []history.Operation
		want   map[string]uint32
		absent bool
	}{
		{"rejected", []history.Operation{ack, rejected}, map[string]uint32{"ack": 4}, false},
		{"unknown", []history.Operation{ack, unknown}, map[string]uint32{"ack": 4, "maybe": 4}, false},
		{"ack-after-unknown", []history.Operation{ack, unknown, newAck}, map[string]uint32{"latest": 4}, false},
		{"delete", []history.Operation{ack, deleteAck}, map[string]uint32{}, true},
		{"unknown-delete", []history.Operation{ack, deleteUnknown}, map[string]uint32{"ack": 4}, true},
		{"unknown-then-rejected", []history.Operation{unknown, rejected}, map[string]uint32{"maybe": 4}, true},
		{"unknown-then-success", []history.Operation{unknown, newAck}, map[string]uint32{"latest": 4}, false},
		{"multiple-unknown", []history.Operation{unknown, operation("write", history.Unknown, "again", 6)}, map[string]uint32{"maybe": 4, "again": 4}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := BuildExpected(append(test.ops, anchor))
			object := got["a"]
			if err != nil || object.MayBeAbsent != test.absent || !reflect.DeepEqual(object.Candidates, test.want) {
				t.Fatalf("invalid expected states: %+v %v", object, err)
			}
		})
	}
}

func TestRejectImpossibleHistory(t *testing.T) {
	ack := operation("write", history.Success, "good", 2)
	rejected := operation("write", history.Rejected, "bad", 4)
	short := operation("read", history.Success, "good", 6)
	short.Size = 3
	overlap := operation("write", history.Success, "overlap", 2)
	for _, ops := range [][]history.Operation{
		nil,
		{ack, rejected, operation("read", history.Success, "bad", 6)},
		{ack, operation("read", history.Success, "corrupt", 6)},
		{ack, short},
		{ack, operation("delete", history.Success, "delete", 4), operation("read", history.Success, "good", 6)},
		{ack, overlap},
	} {
		if _, err := BuildExpected(ops); err == nil {
			t.Fatalf("accepted invalid history: %+v", ops)
		}
	}
}
