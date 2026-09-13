package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/model"
	"omnistorage/tests/robustness/validate"
)

func main() {
	mode := flag.String("mode", "workload", "workload or validate")
	monitorsValue := flag.String("monitors", "172.30.0.11:3333,172.30.0.12:3333,172.30.0.13:3333", "comma-separated Monitor gRPC addresses")
	poolID := flag.Uint64("pool-id", 1, "OmniStore pool ID")
	duration := flag.Duration("duration", 90*time.Second, "workload duration")
	workers := flag.Int("workers", 4, "number of independent object workers")
	interval := flag.Duration("interval", 10*time.Millisecond, "minimum delay between operations from one worker")
	requestTimeout := flag.Duration("request-timeout", 2*time.Second, "per-request timeout")
	maxRetries := flag.Int("max-retries", 2, "SDK retries after the first request")
	historyPath := flag.String("history", "history.jsonl", "JSONL operation history")
	flag.Parse()

	monitors := strings.Split(*monitorsValue, ",")
	if dir := filepath.Dir(*historyPath); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fatal(err)
		}
	}

	switch *mode {
	case "workload":
		if *workers < 1 {
			fatal(fmt.Errorf("workers must be positive"))
		}
		if err := runWorkload(context.Background(), workloadConfig{
			Monitors: monitors, PoolID: *poolID, Duration: *duration,
			Workers: *workers, Interval: *interval, RequestTimeout: *requestTimeout, MaxRetries: *maxRetries,
		}, *historyPath); err != nil {
			fatal(err)
		}
	case "validate":
		operations, err := model.ReadHistory(*historyPath)
		if err != nil {
			fatal(err)
		}
		client, err := omnistore.New(omnistore.Config{
			Monitors: monitors, DialTimeout: 2 * time.Second,
			RequestTimeout: *requestTimeout, MaxRetries: *maxRetries,
		})
		if err != nil {
			fatal(err)
		}
		defer client.Close()
		if err := validate.Validate(context.Background(), client, operations, *poolID); err != nil {
			fatal(err)
		}
		fmt.Printf("[robustness] validated %d operations and %d durable objects\n", len(operations), len(model.BuildExpected(operations)))
	default:
		fatal(fmt.Errorf("unknown mode %q", *mode))
	}
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "[robustness] %v\n", err)
	os.Exit(1)
}
