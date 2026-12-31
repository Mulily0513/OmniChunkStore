package main

import (
	"path/filepath"
	"strings"
	"testing"

	"omnistorage/tests/robustness/history"
)

func TestMutableReplicaManifest(t *testing.T) {
	root := t.TempDir()
	first, second := strings.Repeat("a", 64), strings.Repeat("b", 64)
	write := func(dataset string, operations ...history.Operation) string {
		t.Helper()
		path := filepath.Join(root, dataset+".jsonl")
		recorder, err := history.NewRecorder(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, op := range operations {
			if err := recorder.Append(op); err != nil {
				t.Fatal(err)
			}
		}
		recorder.Close()
		return path
	}
	operation := func(kind, object, digest, status string, time int64) history.Operation {
		return history.Operation{ID: object + ":" + kind + ":" + status, PoolID: 1, Type: kind,
			ObjectID: "robustness/" + object, Size: 16, SHA256: digest, Status: status,
			StartedAt: time, FinishedAt: time}
	}
	baseline := write("baseline", operation("write", "baseline-0", first, history.Success, 1))
	active := write("active",
		operation("write", "active-0", first, history.Success, 1),
		operation("write", "active-0", second, history.Rejected, 2),
		operation("write", "active-1", first, history.Success, 1),
		operation("write", "active-1", second, history.Unknown, 2))
	recovery := write("recovery",
		operation("write", "recovery-0", second, history.Success, 1),
		operation("write", "recovery-1", second, history.Success, 1),
		operation("delete", "recovery-1", "", history.Success, 2))
	var contents strings.Builder
	if err := writeMutableReplicaManifest(&contents, 1, baseline, active, recovery); err != nil {
		t.Fatal(err)
	}
	want := "robustness/baseline-0\t16\t" + first + "\n" + "robustness/active-0\t16\t" + first + "\n" +
		"robustness/recovery-0\t16\t" + second + "\n"
	if contents.String() != want {
		t.Fatalf("unexpected replica expectations:\n%s", contents.String())
	}
	for _, test := range []struct {
		name string
		ops  []history.Operation
	}{
		{"mixed-dataset", []history.Operation{operation("write", "active-0", first, history.Success, 1)}},
		{"ambiguous-baseline", []history.Operation{
			operation("write", "baseline-0", first, history.Success, 1),
			operation("write", "baseline-0", second, history.Unknown, 2),
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			contents.Reset()
			if err := writeMutableReplicaManifest(&contents, 1, write(test.name, test.ops...), active, recovery); err == nil || contents.Len() != 0 {
				t.Fatalf("invalid manifest did not fail atomically: error=%v manifest=%q", err, contents.String())
			}
		})
	}
}
