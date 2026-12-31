package history

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	omnistore "omnistorage/sdk/go"
)

func TestRecorderRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.jsonl")
	recorder, err := NewRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	op := Operation{ID: "request", PoolID: 1, Type: "put", Status: Unknown,
		Data: []byte{0, 1, 255}, Size: 3, StartedAt: 1, FinishedAt: 2,
		SHA256: strings.Repeat("a", 64)}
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
	valid := `{"id":"a","type":"delete","pool_id":1,"object_id":"data","status":"success","started_at":1,"finished_at":2}`
	for _, malformed := range []string{"", `null`, `{}`, `{"id":"partial"`, valid + "\n" + valid, strings.Replace(valid, `"finished_at":2`, `"finished_at":0`, 1)} {
		if _, err := ReadHistoryFrom(strings.NewReader(malformed)); err == nil {
			t.Fatalf("silently accepted invalid history: %q", malformed)
		}
	}
}

func TestOperationOutcomes(t *testing.T) {
	for _, test := range []struct {
		name     string
		count    int
		err      error
		mutation bool
		want     string
		class    string
	}{
		{"success", 8, nil, true, Success, ""},
		{"short-write", 7, nil, true, Mismatch, "data-mismatch"},
		{"short-read", 7, nil, false, Mismatch, "data-mismatch"},
		{"partial-error", 7, omnistore.ErrUnavailable, true, Mismatch, "data-mismatch"},
		{"invalid", 0, omnistore.ErrInvalidArgument, true, Rejected, "invalid-argument"},
		{"not-leader", 0, omnistore.ErrNotLeader, true, Rejected, "not-leader"},
		{"unavailable", 0, omnistore.ErrUnavailable, true, Unknown, "unavailable"},
		{"ambiguous-timeout", 0, context.DeadlineExceeded, true, Unknown, "timeout"},
		{"ambiguous-cancel", 0, context.Canceled, true, Unknown, "canceled"},
		{"uncertain", 0, fmt.Errorf("wire: %w", omnistore.ErrUnknownOutcome), true, Unknown, "unknown-outcome"},
		{"read-timeout", 0, context.DeadlineExceeded, false, Rejected, "timeout"},
	} {
		t.Run(test.name, func(t *testing.T) {
			op := Operation{Type: "write", Status: Success}
			RecordCount(&op, test.count, 8, test.err, test.mutation)
			if op.Status != test.want || op.ErrorClass != test.class {
				t.Fatalf("got %s/%s, want %s/%s", op.Status, op.ErrorClass, test.want, test.class)
			}
		})
	}
}
