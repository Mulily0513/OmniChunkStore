package policy

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"time"

	"omnistorage/tests/robustness/history"
)

type Timeline struct {
	Injecting, Active, Restart, Ended, Recovered, Validating int64
}

func ReadTimeline(reader io.Reader) (Timeline, error) {
	decoder := json.NewDecoder(reader)
	var ordered []int64
	for _, phase := range []string{"baseline", "fault-injecting", "fault-active", "restart-started", "fault-ended", "recovered", "validating"} {
		var event struct {
			Phase    string `json:"phase"`
			Time     int64  `json:"time_ns"`
			Evidence string `json:"evidence"`
		}
		if err := decoder.Decode(&event); err != nil {
			return Timeline{}, fmt.Errorf("missing timeline phase %s: %w", phase, err)
		}
		if event.Phase != phase || event.Time <= 0 || len(ordered) > 0 && event.Time <= ordered[len(ordered)-1] {
			return Timeline{}, fmt.Errorf("invalid timeline phase %q/time %d, expected %s", event.Phase, event.Time, phase)
		}
		if (phase == "fault-active" || phase == "fault-ended" || phase == "recovered") && event.Evidence == "" {
			return Timeline{}, fmt.Errorf("phase %s has no observed evidence", phase)
		}
		ordered = append(ordered, event.Time)
	}
	var extra json.RawMessage
	if decoder.Decode(&extra) != io.EOF {
		return Timeline{}, fmt.Errorf("extra or invalid timeline events")
	}
	return Timeline{Injecting: ordered[1], Active: ordered[2], Restart: ordered[3], Ended: ordered[4], Recovered: ordered[5], Validating: ordered[6]}, nil
}

type Limits struct {
	MinSamples       int
	MinDeleteSamples int
	RecoveryTimeout  time.Duration
	ReadOnlyFault   bool
	ReadWriteFault  bool
	ElectionGrace   time.Duration
	MaxSuccessGap   time.Duration
	MinFaultSuccess int
}

type Counts struct {
	Attempted       int     `json:"attempted"`
	Success         int     `json:"success"`
	Unknown         int     `json:"unknown"`
	Rejected        int     `json:"rejected"`
	Mismatch        int     `json:"mismatch"`
	ExpectedError   int     `json:"expected_error"`
	Timeout         int     `json:"timeout"`
	Unavailable     int     `json:"unavailable"`
	UnexpectedError int     `json:"unexpected_error"`
	SuccessRate     float64 `json:"success_rate"`
}

type Availability struct {
	FirstSuccessAfterFaultNS    *int64 `json:"first_success_after_fault_ns"`
	FirstSuccessAfterRecoveryNS *int64 `json:"first_success_after_recovery_ns"`
	LongestUnavailableNS        int64  `json:"longest_unavailable_ns"`
}

type Report struct {
	ByDataset      map[string]map[string]map[string]*Counts `json:"by_dataset_phase_operation"`
	Availability   map[string]Availability                  `json:"availability"`
	ClusterReadyMS int64                                    `json:"cluster_ready_ms"`
	RecoveryMS     *int64                                   `json:"recovery_ms"`
	FaultActiveNS  int64                                    `json:"fault_active_ns"`
	FaultRestartNS int64                                    `json:"fault_restart_ns"`
	FaultEndedNS   int64                                    `json:"fault_ended_ns"`
	RecoveredNS    int64                                    `json:"recovered_ns"`
	Pass           bool                                     `json:"pass"`
	Failures       []string                                 `json:"failures,omitempty"`
}

func phase(op history.Operation, timing Timeline) string {
	injection := timing.Injecting
	if injection == 0 {
		injection = timing.Active
	}
	switch {
	case op.FinishedAt < injection:
		return "baseline"
	case op.StartedAt >= injection && op.FinishedAt < timing.Active:
		return "fault-injecting"
	case timing.Validating > 0 && op.StartedAt >= timing.Validating:
		return "validating"
	case op.StartedAt >= timing.Recovered && (timing.Validating == 0 || op.FinishedAt < timing.Validating):
		return "recovered"
	case op.StartedAt >= timing.Active && op.FinishedAt < timing.Restart:
		return "fault-active"
	case op.StartedAt >= timing.Restart && op.FinishedAt < timing.Recovered:
		return "recovering"
	default:
		return "overlapping"
	}
}

func Evaluate(active, baseline, recovery []history.Operation, timeline Timeline, mutation string, limits Limits) Report {
	return EvaluateWithDelete(active, baseline, recovery, nil, timeline, mutation, limits)
}

func EvaluateWithDelete(active, baseline, recovery, deleteOps []history.Operation, timeline Timeline, mutation string, limits Limits) Report {
	report := Report{ByDataset: make(map[string]map[string]map[string]*Counts),
		Availability:   make(map[string]Availability),
		FaultActiveNS:  timeline.Active,
		FaultRestartNS: timeline.Restart, FaultEndedNS: timeline.Ended, RecoveredNS: timeline.Recovered}
	if limits.MinSamples < 1 || limits.RecoveryTimeout <= 0 || timeline.Active <= 0 || timeline.Restart <= timeline.Active || timeline.Ended <= timeline.Restart || timeline.Recovered <= timeline.Ended {
		report.Failures = append(report.Failures, "missing or invalid timeline or limits")
		return report
	}
	clusterReady := time.Duration(timeline.Recovered - timeline.Ended)
	report.ClusterReadyMS = clusterReady.Milliseconds()
	if limits.MinFaultSuccess < 1 {
		limits.MinFaultSuccess = 1
	}
	steadyReads, steadyWrites := 0, 0
	steadyStart := timeline.Active
	if limits.ReadWriteFault {
		steadyStart += int64(limits.ElectionGrace)
	}
	successes := map[string][]int64{}
	datasets := map[string][]history.Operation{"active": active, "baseline": baseline, "recovery": recovery}
	if len(deleteOps) > 0 || limits.ReadOnlyFault || limits.MinDeleteSamples > 0 {
		datasets["delete"] = deleteOps
	}
	for dataset, operations := range datasets {
		var unavailable Availability
		phases := make(map[string]map[string]*Counts)
		report.ByDataset[dataset] = phases
		for _, op := range operations {
			stage := phase(op, timeline)
			if phases[stage] == nil {
				phases[stage] = make(map[string]*Counts)
			}
			if phases[stage][op.Type] == nil {
				phases[stage][op.Type] = &Counts{}
			}
			counts := phases[stage][op.Type]
			counts.Attempted++
			switch op.Status {
			case history.Success:
				counts.Success++
				if dataset == "baseline" && op.Type == "read" || dataset == "active" && op.Type == mutation {
					if stage == "fault-active" {
						first(&unavailable.FirstSuccessAfterFaultNS, op.FinishedAt-timeline.Active)
						if op.StartedAt >= steadyStart {
							successes[dataset] = append(successes[dataset], op.FinishedAt)
						}
					}
					if stage == "recovered" {
						first(&unavailable.FirstSuccessAfterRecoveryNS, op.FinishedAt-timeline.Recovered)
					}
				}
				if stage == "fault-active" && op.StartedAt >= steadyStart {
					if dataset == "baseline" && op.Type == "read" {
						steadyReads++
					}
					if dataset == "active" && op.Type == mutation {
						steadyWrites++
					}
				}
			case history.Unknown:
				counts.Unknown++
			case history.Rejected:
				counts.Rejected++
			case history.Mismatch:
				counts.Mismatch++
				if counts.Mismatch == 1 {
					report.Failures = append(report.Failures, fmt.Sprintf("%s/%s mismatch: %s (%s)", dataset, stage, op.ID, op.Error))
				}
			}
			if op.ExpectedError {
				counts.ExpectedError++
			}
			if op.ErrorClass == "timeout" {
				counts.Timeout++
			}
			if op.ErrorClass == "unavailable" {
				counts.Unavailable++
			}
			if (op.Status == history.Unknown || op.Status == history.Rejected) && !op.ExpectedError {
				switch op.ErrorClass {
				case "timeout", "canceled", "unavailable", "unknown-outcome", "not-leader":
					counts.ExpectedError++
				case "":
				default:
					counts.UnexpectedError++
					if counts.UnexpectedError == 1 {
						report.Failures = append(report.Failures, fmt.Sprintf("%s/%s unexpected %s: %s (%s)", dataset, stage, op.ErrorClass, op.ID, op.Error))
					}
				}
			}
			counts.SuccessRate = float64(counts.Success) / float64(counts.Attempted)
		}
		if dataset != "recovery" {
			unavailable.LongestUnavailableNS = longestGap(steadyStart, timeline.Restart, successes[dataset])
			report.Availability[dataset] = unavailable
		}
	}
	counts := func(dataset, stage, operation string) Counts {
		if counts := report.ByDataset[dataset][stage][operation]; counts != nil {
			return *counts
		}
		return Counts{}
	}
	activeFault := counts("active", "fault-active", mutation)
	baselineFault := counts("baseline", "fault-active", "read")
	if activeFault.Attempted < limits.MinSamples || baselineFault.Attempted < limits.MinSamples {
		report.Failures = append(report.Failures, "insufficient requests completed wholly inside the fault window")
	}
	if counts("active", "baseline", mutation).Success == 0 || counts("active", "recovered", mutation).Success == 0 {
		report.Failures = append(report.Failures, "no acknowledged mutation before fault or after recovery")
	}
	if timeline.Validating > 0 {
		for _, operation := range []string{mutation, "read", "delete"} {
			if counts("recovery", "validating", operation).Success == 0 {
				report.Failures = append(report.Failures, fmt.Sprintf("recovery dataset did not confirm %s during validation", operation))
			}
		}
	}
	if limits.ReadOnlyFault {
		for _, operation := range []string{mutation, "delete"} {
			if counts("active", "fault-active", operation).Success > 0 {
				report.Failures = append(report.Failures, fmt.Sprintf("fault window violates required-replica policy: %s acknowledged without all replicas", operation))
			}
		}
		requiredDeletes := limits.MinDeleteSamples
		if requiredDeletes < 1 {
			requiredDeletes = 1
		}
		deleteFault := counts("delete", "fault-active", "delete")
		if deleteFault.Attempted < requiredDeletes {
			report.Failures = append(report.Failures, "insufficient independent delete requests completed wholly inside the fault window")
		}
		if deleteFault.Success > 0 {
			report.Failures = append(report.Failures, "fault window violates required-replica policy: delete acknowledged without all replicas")
		}
		if timeline.Validating > 0 {
			if counts("delete", "validating", "delete").Success == 0 || counts("delete", "validating", "stat-deleted").Rejected == 0 {
				report.Failures = append(report.Failures, "delete dataset did not confirm idempotent retry and absence during validation")
			}
		}
		if baselineFault.Success < limits.MinFaultSuccess {
			report.Failures = append(report.Failures, "fault window violates required-replica policy: insufficient successful baseline reads")
		}
	}
	if limits.ReadWriteFault && (limits.ElectionGrace < 0 || steadyReads < limits.MinFaultSuccess || steadyWrites < limits.MinFaultSuccess) {
		report.Failures = append(report.Failures, "fault window violates surviving quorum policy: no successful read or write after election grace")
	}
	if limits.MaxSuccessGap > 0 {
		for _, dataset := range []string{"baseline", "active"} {
			required := limits.ReadWriteFault || limits.ReadOnlyFault && dataset == "baseline"
			if required && time.Duration(report.Availability[dataset].LongestUnavailableNS) > limits.MaxSuccessGap {
				report.Failures = append(report.Failures, fmt.Sprintf("%s: gap between verified successes exceeded %s", dataset, limits.MaxSuccessGap))
			}
		}
	}
	firstRead := report.Availability["baseline"].FirstSuccessAfterRecoveryNS
	firstMutation := report.Availability["active"].FirstSuccessAfterRecoveryNS
	if clusterReady > limits.RecoveryTimeout {
		report.Failures = append(report.Failures, "cluster readiness exceeded recovery timeout")
	}
	if firstRead == nil || firstMutation == nil {
		report.Failures = append(report.Failures, "recovery requires a completed baseline read and active mutation started after cluster readiness")
	} else {
		last := *firstRead
		if *firstMutation > last {
			last = *firstMutation
		}
		recovery := clusterReady + time.Duration(last)
		milliseconds := recovery.Milliseconds()
		report.RecoveryMS = &milliseconds
		if recovery > limits.RecoveryTimeout {
			report.Failures = append(report.Failures, "data path recovery exceeded timeout")
		}
	}
	report.Pass = len(report.Failures) == 0
	return report
}

func first(current **int64, value int64) {
	if *current == nil || value < **current {
		*current = &value
	}
}

func longestGap(start, end int64, times []int64) int64 {
	if start >= end {
		return 0
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	longest, previous := int64(0), start
	for _, sample := range times {
		if gap := sample - previous; gap > longest {
			longest = gap
		}
		previous = sample
	}
	if tail := end - previous; tail > longest {
		longest = tail
	}
	return longest
}
