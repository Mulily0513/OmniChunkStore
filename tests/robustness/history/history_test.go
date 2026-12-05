package history

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestRecorderRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.jsonl")
	recorder, err := NewRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	op := Operation{ID: "request", Type: "put", Status: "unknown", Data: []byte{0, 1, 255}, Size: 3}
	if err := recorder.Append(op); err != nil {
		t.Fatal(err)
	}
	if err := recorder.Close(); err != nil {
		t.Fatal(err)
	}
	operations, err := ReadHistory(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || string(operations[0].Data) != string(op.Data) || operations[0].Status != "unknown" {
		t.Fatalf("bad round-trip: %+v", operations)
	}
}
func TestRejectTruncatedHistory(t *testing.T) {
	if _, err := ReadHistoryFrom(strings.NewReader("{\"id\":\"partial\"")); err == nil {
		t.Fatal("silently accepted incomplete history")
	}
}
