package policy

import (
	"strings"
	"testing"
	"time"

	"omnistorage/tests/robustness/history"
)

func TestFaultWindowRequiresCompletedOperations(t *testing.T) {
	operation := func(kind, status string, start, finish int64) history.Operation {
		return history.Operation{Type: kind, StartedAt: start, FinishedAt: finish, Status: status}
	}
	timeline := Timeline{Active: 100, Restart: 200, Ended: 300, Recovered: 400}
	for _, test := range []struct {
		name                     string
		mutation, historicalRead history.Operation
		timeout                  time.Duration
		pass                     bool
	}{
		{"expected", operation("put", history.Unknown, 110, 120), operation("read", history.Success, 120, 130), time.Second, true},
		{"all unavailable", operation("put", history.Unknown, 110, 120), operation("read", history.Rejected, 120, 130), time.Second, false},
		{"unsafe write ACK", operation("put", history.Success, 110, 120), operation("read", history.Success, 120, 130), time.Second, false},
		{"write crossing fault removal", operation("put", history.Success, 110, 401), operation("read", history.Success, 120, 130), time.Second, false},
		{"read crossing fault removal", operation("put", history.Unknown, 110, 120), operation("read", history.Success, 120, 401), time.Second, false},
		{"baseline mismatch", operation("put", history.Unknown, 110, 120), operation("read", history.Mismatch, 120, 130), time.Second, false},
		{"slow recovery", operation("put", history.Unknown, 110, 120), operation("read", history.Success, 120, 130), 99 * time.Nanosecond, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			active := []history.Operation{
				operation("put", history.Success, 80, 90), test.mutation, operation("put", history.Success, 410, 420),
			}
			reads := []history.Operation{test.historicalRead, operation("read", history.Success, 410, 415)}
			deletes := []history.Operation{operation("delete", history.Unknown, 115, 125)}
			report := EvaluateWithDelete(active, reads, nil, deletes, timeline, "put", Limits{
				MinSamples: 1, MinDeleteSamples: 1, RecoveryTimeout: test.timeout, ReadOnlyFault: true,
			})
			if report.Pass != test.pass {
				t.Fatalf("unexpected report: %+v", report)
			}
		})
	}
}

func TestSurvivingQuorumRequiresAvailabilityAfterGrace(t *testing.T) {
	timeline := Timeline{Active: 100, Restart: 200, Ended: 300, Recovered: 400}
	limits := Limits{MinSamples: 1, RecoveryTimeout: time.Second, ReadWriteFault: true, ElectionGrace: 50 * time.Nanosecond}
	for _, test := range []struct {
		name                      string
		readOutcome, writeOutcome string
		writeFinish               int64
		pass                      bool
	}{
		{"healthy quorum", history.Success, history.Success, 180, true},
		{"unavailable", history.Rejected, history.Unknown, 180, false},
		{"write crossing recovery", history.Success, history.Success, 410, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			active := []history.Operation{
				{Type: "write", Status: history.Success, StartedAt: 50, FinishedAt: 55},
				{Type: "write", Status: history.Success, StartedAt: 110, FinishedAt: 120},
				{Type: "write", Status: test.writeOutcome, StartedAt: 170, FinishedAt: test.writeFinish},
				{Type: "write", Status: history.Success, StartedAt: 420, FinishedAt: 430},
			}
			baseline := []history.Operation{
				{Type: "read", Status: test.readOutcome, StartedAt: 170, FinishedAt: 180},
				{Type: "read", Status: history.Success, StartedAt: 420, FinishedAt: 430},
			}
			if result := Evaluate(active, baseline, nil, timeline, "write", limits); result.Pass != test.pass {
				t.Fatalf("unexpected result: %+v", result)
			}
		})
	}
}

func TestRequiredReplicaPolicyRejectsDeleteACK(t *testing.T) {
	timeline := Timeline{Active: 100, Restart: 200, Ended: 300, Recovered: 400}
	active := []history.Operation{
		{Type: "put", Status: history.Success, StartedAt: 50, FinishedAt: 60},
		{Type: "put", Status: history.Unknown, StartedAt: 110, FinishedAt: 120},
		{Type: "delete", Status: history.Unknown, StartedAt: 130, FinishedAt: 140},
		{Type: "put", Status: history.Success, StartedAt: 410, FinishedAt: 420},
	}
	baseline := []history.Operation{
		{Type: "read", Status: history.Success, StartedAt: 150, FinishedAt: 160},
		{Type: "read", Status: history.Success, StartedAt: 410, FinishedAt: 415},
	}
	deletes := []history.Operation{{Type: "delete", Status: history.Unknown, StartedAt: 135, FinishedAt: 145}}
	limits := Limits{MinSamples: 1, MinDeleteSamples: 1, RecoveryTimeout: time.Second, ReadOnlyFault: true}
	if report := EvaluateWithDelete(active, baseline, nil, deletes, timeline, "put", limits); !report.Pass {
		t.Fatalf("unexpected rejection of uncertain delete: %+v", report)
	}
	active[2].Status = history.Success
	if report := EvaluateWithDelete(active, baseline, nil, deletes, timeline, "put", limits); report.Pass || len(report.Failures) != 1 || !strings.Contains(report.Failures[0], "delete acknowledged") {
		t.Fatalf("unexpected report for unsafe delete ACK: %+v", report)
	}
	active[2].FinishedAt = 410
	if report := EvaluateWithDelete(active, baseline, nil, deletes, timeline, "put", limits); !report.Pass {
		t.Fatalf("delete spanning recovery is not an in-fault ACK: %+v", report)
	}
}

func TestRecoveryDatasetRequiresSeparateValidatedOperations(t *testing.T) {
	timeline := Timeline{Active: 100, Restart: 200, Ended: 300, Recovered: 400, Validating: 500}
	operation := func(kind string, at int64) history.Operation {
		return history.Operation{Type: kind, StartedAt: at, FinishedAt: at + 1, Status: history.Success}
	}
	active := []history.Operation{operation("write", 50), operation("write", 150), operation("write", 450), operation("delete", 520)}
	baseline := []history.Operation{operation("read", 150), operation("read", 450)}
	recovery := []history.Operation{operation("write", 510), operation("read", 520), operation("delete", 530)}
	limits := Limits{MinSamples: 1, RecoveryTimeout: time.Second, ReadWriteFault: true}
	if report := Evaluate(active, baseline, recovery, timeline, "write", limits); !report.Pass ||
		report.ByDataset["recovery"]["validating"]["read"].Success != 1 {
		t.Fatalf("unexpected complete report: %+v", report)
	}
	for _, invalid := range [][]history.Operation{nil, recovery[:2], {operation("write", 450), recovery[1], recovery[2]}} {
		if report := Evaluate(active, baseline, invalid, timeline, "write", limits); report.Pass ||
			!strings.Contains(strings.Join(report.Failures, ";"), "recovery dataset did not confirm") {
			t.Fatalf("accepted missing or misplaced recovery evidence: %+v", report)
		}
	}
}

func TestRecoveryDeadlineIncludesCompletedDataRequests(t *testing.T) {
	unit := int64(time.Millisecond)
	timeline := Timeline{Active: 100 * unit, Restart: 200 * unit, Ended: 300 * unit, Recovered: 400 * unit}
	op := func(kind, status string, start, finish int64) history.Operation {
		return history.Operation{Type: kind, StartedAt: start * unit, FinishedAt: finish * unit, Status: status}
	}
	limits := Limits{MinSamples: 1, MinDeleteSamples: 1, RecoveryTimeout: 150 * time.Millisecond, ReadOnlyFault: true}
	deletes := []history.Operation{op("delete", history.Unknown, 115, 125)}
	for _, test := range []struct {
		name      string
		read, put history.Operation
		failure   string
	}{
		{"both restored", op("read", history.Success, 420, 425), op("put", history.Success, 440, 450), ""},
		{"late read", op("read", history.Success, 420, 451), op("put", history.Success, 410, 415), "data path recovery exceeded timeout"},
		{"late put", op("read", history.Success, 420, 425), op("put", history.Success, 449, 451), "data path recovery exceeded timeout"},
		{"read starts before cluster readiness", op("read", history.Success, 395, 420), op("put", history.Success, 410, 415), "recovery requires a completed baseline read"},
		{"read rejected", op("read", history.Rejected, 420, 425), op("put", history.Success, 410, 415), "recovery requires a completed baseline read"},
	} {
		t.Run(test.name, func(t *testing.T) {
			active := []history.Operation{op("put", history.Success, 50, 60), op("put", history.Unknown, 110, 120), test.put}
			baseline := []history.Operation{op("read", history.Success, 150, 160), test.read}
			report := EvaluateWithDelete(active, baseline, nil, deletes, timeline, "put", limits)
			if report.ClusterReadyMS != 100 || report.Pass != (test.failure == "") {
				t.Fatalf("unexpected recovery report: %+v", report)
			}
			if test.failure != "" && !strings.Contains(strings.Join(report.Failures, ";"), test.failure) {
				t.Fatalf("missing recovery failure: %+v", report)
			}
			if report.Pass && (report.RecoveryMS == nil || *report.RecoveryMS != 150) {
				t.Fatalf("wrong data path recovery duration: %+v", report)
			}
		})
	}
}

func TestRejectMissingFaultPhase(t *testing.T) {
	valid := `{"phase":"baseline","time_ns":1}
{"phase":"fault-injecting","time_ns":2}
{"phase":"fault-active","time_ns":3,"evidence":"process exited"}
{"phase":"restart-started","time_ns":4}
{"phase":"fault-ended","time_ns":5,"evidence":"process started"}
{"phase":"recovered","time_ns":6,"evidence":"PG ready"}
{"phase":"validating","time_ns":7}`
	if _, err := ReadTimeline(strings.NewReader(valid)); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"", valid + "\n{", valid[:strings.LastIndexByte(valid, '\n')],
		strings.Replace(valid, "fault-active", "fault-command-executed", 1),
		strings.Replace(valid, `"time_ns":3`, `"time_ns":2`, 1), strings.Replace(valid, "process exited", "", 1)} {
		if _, err := ReadTimeline(strings.NewReader(invalid)); err == nil {
			t.Fatalf("accepted invalid timeline %q", invalid)
		}
	}
}

func TestIndependentDeleteSamplesRequiredForReadOnlyFault(t *testing.T) {
	timeline := Timeline{Active: 100, Restart: 200, Ended: 300, Recovered: 400, Validating: 500}
	op := func(kind, status string, start, finish int64) history.Operation {
		return history.Operation{Type: kind, StartedAt: start, FinishedAt: finish, Status: status}
	}
	active := []history.Operation{
		op("put", history.Success, 50, 60),
		op("put", history.Unknown, 110, 120),
		op("put", history.Success, 410, 420),
	}
	baseline := []history.Operation{
		op("read", history.Success, 130, 140),
		op("read", history.Success, 410, 420),
	}
	recovery := []history.Operation{
		op("put", history.Success, 510, 520),
		op("read", history.Success, 520, 530),
		op("delete", history.Success, 530, 540),
	}
	limits := Limits{MinSamples: 1, MinDeleteSamples: 2, RecoveryTimeout: time.Second, ReadOnlyFault: true}
	for _, tc := range []struct {
		name    string
		deletes []history.Operation
		want    string
	}{
		{"missing delete ops", nil, "insufficient independent delete requests"},
		{"insufficient delete ops", []history.Operation{
			op("delete", history.Unknown, 110, 120),
			op("delete", history.Success, 510, 520),
			op("stat-deleted", history.Rejected, 520, 530),
		}, "insufficient independent delete requests"},
		{"overlapping fault removal", []history.Operation{
			op("delete", history.Unknown, 110, 120),
			op("delete", history.Unknown, 190, 200),
			op("delete", history.Success, 510, 520),
			op("stat-deleted", history.Rejected, 520, 530),
		}, "insufficient independent delete requests"},
		{"false delete ACK", []history.Operation{
			op("delete", history.Unknown, 110, 120),
			op("delete", history.Success, 130, 140),
			op("delete", history.Success, 510, 520),
			op("stat-deleted", history.Rejected, 520, 530),
		}, "delete acknowledged without all replicas"},
		{"delete mismatch", []history.Operation{
			op("delete", history.Unknown, 110, 120),
			op("delete", history.Mismatch, 130, 140),
			op("delete", history.Success, 510, 520),
			op("stat-deleted", history.Rejected, 520, 530),
		}, "mismatch"},
		{"missing recovery retry", []history.Operation{
			op("delete", history.Unknown, 110, 120),
			op("delete", history.Rejected, 130, 140),
			op("stat-deleted", history.Rejected, 520, 530),
		}, "did not confirm idempotent retry and absence"},
		{"missing stat deleted", []history.Operation{
			op("delete", history.Unknown, 110, 120),
			op("delete", history.Rejected, 130, 140),
			op("delete", history.Success, 510, 520),
		}, "did not confirm idempotent retry and absence"},
		{"valid pass", []history.Operation{
			op("delete", history.Unknown, 110, 120),
			op("delete", history.Rejected, 130, 140),
			op("delete", history.Success, 510, 520),
			op("stat-deleted", history.Rejected, 520, 530),
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report := EvaluateWithDelete(active, baseline, recovery, tc.deletes, timeline, "put", limits)
			if report.Pass != (tc.want == "") {
				t.Fatalf("unexpected pass=%v report=%+v", report.Pass, report)
			}
			if tc.want != "" && !strings.Contains(strings.Join(report.Failures, ";"), tc.want) {
				t.Fatalf("missing failure %q in %+v", tc.want, report.Failures)
			}
		})
	}
}
