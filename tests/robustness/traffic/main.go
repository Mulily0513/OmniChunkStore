package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
	immutabletraffic "omnistorage/tests/robustness/immutable/traffic"
	immutablevalidate "omnistorage/tests/robustness/immutable/validate"
	mutabletraffic "omnistorage/tests/robustness/mutable/traffic"
	mutablevalidate "omnistorage/tests/robustness/mutable/validate"
	"omnistorage/tests/robustness/policy"
)

func main() {
	mode := flag.String("mode", "workload", "workload, validate, seed, report, or concurrent")
	poolMode := flag.String("pool-mode", "mutable", "mutable or immutable pool contract")
	monitorsValue := flag.String("monitors", "omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333", "comma-separated Monitor gRPC addresses")
	poolID := flag.Uint64("pool-id", 1, "OmniStore pool ID")
	transport := flag.String("transport", "tcp", "required data transport: tcp or rdma")
	duration := flag.Duration("duration", 90*time.Second, "workload duration")
	workers := flag.Int("workers", 4, "number of independent object workers")
	seed := flag.Int64("seed", 1, "replayable Mutable payload and offset seed")
	interval := flag.Duration("interval", 10*time.Millisecond, "minimum delay between worker steps")
	requestTimeout := flag.Duration("request-timeout", 2*time.Second, "per-request timeout")
	maxRetries := flag.Int("max-retries", 2, "SDK retries after the first request")
	connections := flag.Int("connections-per-osd", 0, "bounded SDK connection limit per OSD; zero uses SDK default")
	historyPath := flag.String("history", "history.jsonl", "JSONL operation history")
	dataset := flag.String("dataset", "baseline", "baseline, delete, or recovery seed dataset")
	baselinePath := flag.String("baseline", "", "optional protected dataset to read during the workload")
	baselineKeys := flag.String("baseline-keys", "", "Mutable baseline keys selected by the SDK for every PG")
	deleteTargets := flag.String("delete-targets", "", "dedicated Immutable delete target seed history (read-only)")
	deleteHistory := flag.String("delete-history", "", "independent Immutable delete worker and recovery retry history")
	deleteInterval := flag.Duration("delete-interval", 200*time.Millisecond, "minimum delay between independent Immutable delete attempts")
	recoveryPath := flag.String("recovery", "", "recovery history for the report and replica manifest")
	timelinePath := flag.String("timeline", "", "fault timeline for workload delete trigger and report mode")
	readOnlyFault := flag.Bool("fault-read-only", false, "require historical reads and prohibit mutations during fault")
	rwFault := flag.Bool("fault-rw", false, "require reads and writes after election grace while fault is still active")
	electionGrace := flag.Duration("election-grace", 6*time.Second, "Mutable leader election and route recovery grace period")
	minSamples := flag.Int("fault-min-samples", 1, "minimum requests of each workload fully inside the fault window")
	minDeleteSamples := flag.Int("fault-min-delete-samples", 0, "minimum independent delete requests wholly inside the fault window")
	minSuccess := flag.Int("fault-min-success", 1, "minimum successes for operations expected to be available")
	maxGap := flag.Duration("max-success-gap", 4*time.Second, "maximum interval without verified successes where availability is required")
	recoveryTimeout := flag.Duration("recovery-timeout", 90*time.Second, "maximum elapsed time from fault removal to observed recovery")
	flag.Parse()
	if *poolMode != "mutable" && *poolMode != "immutable" {
		fatal(fmt.Errorf("unknown pool mode %q", *poolMode))
	}
	if *transport != "tcp" && *transport != "rdma" {
		fatal(fmt.Errorf("unknown or non-strict transport %q", *transport))
	}
	if *poolID == 0 || *requestTimeout <= 0 || *maxRetries < 0 {
		fatal(fmt.Errorf("pool ID and timeout must be positive; retries cannot be negative"))
	}
	if *connections < 0 || *connections > 64 {
		fatal(fmt.Errorf("connections per OSD must be zero (default) or 1 through 64"))
	}
	fmt.Fprintf(os.Stderr, "[robustness] connections-per-osd=%d (0=SDK default)\n", *connections)
	monitors := strings.Split(*monitorsValue, ",")
	if dir := filepath.Dir(*historyPath); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fatal(err)
		}
	}
	config := omnistore.Config{
		Monitors: monitors, DataTransport: *transport, DialTimeout: 2 * time.Second,
		RequestTimeout: *requestTimeout, MaxRetries: *maxRetries, ConnectionsPerOSD: *connections,
	}
	switch *mode {
	case "mutable-replica-manifest":
		if *poolMode != "mutable" {
			fatal(fmt.Errorf("Mutable replica manifest requires a Mutable pool"))
		}
		if err := writeMutableReplicaManifest(os.Stdout, *poolID, *baselinePath, *historyPath, *recoveryPath); err != nil {
			fatal(err)
		}
	case "replica-manifest", "baseline-manifest":
		if *poolMode != "immutable" {
			fatal(fmt.Errorf("replica manifest requires Immutable pool"))
		}
		datasets := [][2]string{{"baseline", *baselinePath}}
		extra := map[string][]history.Operation{}
		if *mode == "replica-manifest" {
			datasets = append(datasets, [2]string{"active", *historyPath}, [2]string{"recovery", *recoveryPath})
			if *deleteTargets != "" && *deleteHistory != "" {
				combined, err := readCombinedHistory(*deleteTargets, *deleteHistory)
				if err != nil {
					fatal(err)
				}
				extra["delete"] = combined
			}
		} else if *deleteTargets != "" {
			ops, err := history.ReadHistory(*deleteTargets)
			if err != nil {
				fatal(err)
			}
			extra["delete-target"] = ops
		}
		manifest, err := immutableReplicaManifestOps(*poolID, datasets, extra)
		if err != nil {
			fatal(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(manifest); err != nil {
			fatal(err)
		}
	case "concurrent":
		if *poolMode != "mutable" {
			fatal(fmt.Errorf("concurrent overlap fixture requires a Mutable pool"))
		}
		recorder, err := history.NewRecorder(*historyPath)
		if err != nil {
			fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), *duration)
		defer cancel()
		defer recorder.Close()
		if err := mutabletraffic.Concurrent(ctx, config, *poolID, *seed, recorder); err != nil {
			fatal(err)
		}
		fmt.Println("[robustness-mutable] concurrent disjoint and overlapping reads/writes validated")
	case "report":
		active, err := history.ReadHistory(*historyPath)
		if err != nil {
			fatal(err)
		}
		baseline, err := history.ReadHistory(*baselinePath)
		if err != nil {
			fatal(err)
		}
		recovery, err := history.ReadHistory(*recoveryPath)
		if err != nil {
			fatal(err)
		}
		timelineFile, err := os.Open(*timelinePath)
		if err != nil {
			fatal(err)
		}
		defer timelineFile.Close()
		timeline, err := policy.ReadTimeline(timelineFile)
		if err != nil {
			fatal(err)
		}
		mutation := "write"
		if *poolMode == "immutable" {
			mutation = "put"
		}
		var deleteOps []history.Operation
		if *deleteHistory != "" {
			deleteOps, err = history.ReadHistory(*deleteHistory)
			if err != nil {
				fatal(err)
			}
		}
		report := policy.EvaluateWithDelete(active, baseline, recovery, deleteOps, timeline, mutation,
			policy.Limits{MinSamples: *minSamples, MinDeleteSamples: *minDeleteSamples, RecoveryTimeout: *recoveryTimeout, ReadOnlyFault: *readOnlyFault,
				ReadWriteFault: *rwFault, ElectionGrace: *electionGrace, MinFaultSuccess: *minSuccess, MaxSuccessGap: *maxGap})
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			fatal(err)
		}
		if !report.Pass {
			fatal(fmt.Errorf("fault traffic failed: %v", report.Failures))
		}
	case "workload":
		if *workers < 1 || *duration <= 0 || *interval < 0 {
			fatal(fmt.Errorf("workers and duration must be positive; interval cannot be negative"))
		}
		if err := runWorkload(context.Background(), workloadConfig{
			PoolMode: *poolMode, Monitors: monitors, PoolID: *poolID, Duration: *duration,
			Workers: *workers, Interval: *interval, RequestTimeout: *requestTimeout, MaxRetries: *maxRetries,
			ConnectionsPerOSD: *connections, DataTransport: *transport,
			BaselinePath:      *baselinePath,
			DeleteTargetsPath: *deleteTargets,
			DeleteHistoryPath: *deleteHistory,
			TimelinePath:      *timelinePath,
			DeleteInterval:    *deleteInterval,
			Seed:              *seed,
		}, *historyPath); err != nil {
			fatal(err)
		}
	case "delete-recover":
		if *poolMode != "immutable" || *deleteTargets == "" || *deleteHistory == "" {
			fatal(fmt.Errorf("delete-recover requires immutable pool, -delete-targets, and -delete-history"))
		}
		ctx, cancel := context.WithTimeout(context.Background(), *duration)
		defer cancel()
		if err := recoverDeletedTargets(ctx, config, *poolID, *deleteTargets, *deleteHistory); err != nil {
			fatal(err)
		}
		fmt.Printf("[robustness-immutable] idempotent delete recovery verified for %s\n", *deleteTargets)
	case "seed":
		if (*dataset != "baseline" && *dataset != "delete" && *dataset != "recovery") || *workers < 1 {
			fatal(fmt.Errorf("invalid dataset %q or object count %d", *dataset, *workers))
		}
		ctx, cancel := context.WithTimeout(context.Background(), *duration)
		defer cancel()
		if err := seedDataset(ctx, config, *poolMode, *dataset, *poolID, *workers, *historyPath, *baselineKeys); err != nil {
			fatal(err)
		}
	case "validate":
		var operations []history.Operation
		var err error
		if *deleteTargets != "" {
			if *poolMode != "immutable" {
				fatal(fmt.Errorf("-delete-targets is only supported for Immutable validation"))
			}
			operations, err = readCombinedHistory(*deleteTargets, *historyPath)
		} else {
			operations, err = history.ReadHistory(*historyPath)
		}
		if err != nil {
			fatal(err)
		}
		if *poolMode == "immutable" {
			client, createErr := omnistore.NewNative(config)
			if createErr != nil {
				fatal(createErr)
			}
			defer client.Close()
			err = immutablevalidate.Validate(context.Background(), client, operations, *poolID)
		} else {
			client, createErr := omnistore.New(config)
			if createErr != nil {
				fatal(createErr)
			}
			defer client.Close()
			err = mutablevalidate.Validate(context.Background(), client, operations, *poolID)
		}
		if err != nil {
			fatal(err)
		}
		fmt.Printf("[robustness-%s] validated %d operations\n", *poolMode, len(operations))
	default:
		fatal(fmt.Errorf("unknown mode %q", *mode))
	}
}

func readCombinedHistory(seedPath, opsPath string) ([]history.Operation, error) {
	seedOps, err := history.ReadHistory(seedPath)
	if err != nil {
		return nil, err
	}
	workerOps, err := history.ReadHistory(opsPath)
	if err != nil {
		return nil, err
	}
	return append(seedOps, workerOps...), nil
}

func recoverDeletedTargets(ctx context.Context, config omnistore.Config, poolID uint64, targetsPath, deleteHistoryPath string) error {
	seedOps, err := history.ReadHistory(targetsPath)
	if err != nil {
		return err
	}
	refs, err := datasetRefs(seedOps, poolID)
	if err != nil {
		return err
	}
	client, err := omnistore.NewNative(config)
	if err != nil {
		return err
	}
	defer client.Close()
	appender, err := history.NewAppender(deleteHistoryPath)
	if err != nil {
		return err
	}
	defer appender.Close()
	for idx, target := range refs {
		ref, err := nativeRef(target)
		if err != nil {
			return err
		}
		for attempt := 0; attempt < 2; attempt++ {
			seq := uint64(idx*10 + attempt + 1)
			ok, err := immutabletraffic.DeleteStep(ctx, client, appender, poolID, 900, seq, ref, target.ObjectID)
			if err != nil {
				return fmt.Errorf("recover delete %s attempt %d: %w", target.ObjectID, attempt+1, err)
			}
			if !ok {
				return fmt.Errorf("recover delete %s attempt %d did not succeed after cluster recovery", target.ObjectID, attempt+1)
			}
		}
		if err := immutabletraffic.StatDeletedStep(ctx, client, appender, poolID, 900, uint64(idx*10+3), ref, target.ObjectID); err != nil {
			return fmt.Errorf("stat deleted %s: %w", target.ObjectID, err)
		}
		if n, err := client.ReadAt(ctx, ref, 0, make([]byte, 1)); n != 0 || !errors.Is(err, omnistore.ErrNotFound) {
			return fmt.Errorf("read deleted %s must return ErrNotFound: n=%d err=%v", target.ObjectID, n, err)
		}
	}
	return nil
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "[robustness] %v\n", err)
	os.Exit(1)
}
