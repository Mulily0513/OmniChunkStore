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
	"omnistorage/tests/robustness/history"
	immutablevalidate "omnistorage/tests/robustness/immutable/validate"
	mutablevalidate "omnistorage/tests/robustness/mutable/validate"
)

func main() {
	mode := flag.String("mode", "workload", "workload or validate")
	poolMode := flag.String("pool-mode", "mutable", "mutable or immutable pool contract")
	monitorsValue := flag.String("monitors", "omnistore-monitor-1:3333,omnistore-monitor-2:3333,omnistore-monitor-3:3333", "comma-separated Monitor gRPC addresses")
	poolID := flag.Uint64("pool-id", 1, "OmniStore pool ID")
	transport := flag.String("transport", "tcp", "required data transport: tcp or rdma")
	duration := flag.Duration("duration", 90*time.Second, "workload duration")
	workers := flag.Int("workers", 4, "number of independent object workers")
	interval := flag.Duration("interval", 10*time.Millisecond, "minimum delay between worker steps")
	requestTimeout := flag.Duration("request-timeout", 2*time.Second, "per-request timeout")
	maxRetries := flag.Int("max-retries", 2, "SDK retries after the first request")
	connections := flag.Int("connections-per-osd", 0, "bounded SDK connection limit per OSD; zero uses SDK default")
	historyPath := flag.String("history", "history.jsonl", "JSONL operation history")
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
	fmt.Printf("[robustness] connections-per-osd=%d (0=SDK default)\n", *connections)
	monitors := strings.Split(*monitorsValue, ",")
	if dir := filepath.Dir(*historyPath); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fatal(err)
		}
	}
	switch *mode {
	case "workload":
		if *workers < 1 || *duration <= 0 || *interval < 0 {
			fatal(fmt.Errorf("workers and duration must be positive; interval cannot be negative"))
		}
		if err := runWorkload(context.Background(), workloadConfig{
			PoolMode: *poolMode, Monitors: monitors, PoolID: *poolID, Duration: *duration,
			Workers: *workers, Interval: *interval, RequestTimeout: *requestTimeout, MaxRetries: *maxRetries,
			ConnectionsPerOSD: *connections, DataTransport: *transport,
		}, *historyPath); err != nil {
			fatal(err)
		}
	case "validate":
		operations, err := history.ReadHistory(*historyPath)
		if err != nil {
			fatal(err)
		}
		config := omnistore.Config{
			Monitors: monitors, DataTransport: *transport, DialTimeout: 2 * time.Second,
			RequestTimeout: *requestTimeout, MaxRetries: *maxRetries,
			ConnectionsPerOSD: *connections,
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

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "[robustness] %v\n", err)
	os.Exit(1)
}
