package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
	immutabletraffic "omnistorage/tests/robustness/immutable/traffic"
	mutabletraffic "omnistorage/tests/robustness/mutable/traffic"
)

type workloadConfig struct {
	PoolMode          string
	Monitors          []string
	PoolID            uint64
	DataTransport     string
	Duration          time.Duration
	Workers           int
	Interval          time.Duration
	RequestTimeout    time.Duration
	MaxRetries        int
	ConnectionsPerOSD int
}

func runWorkload(ctx context.Context, cfg workloadConfig, historyPath string) error {
	recorder, err := history.NewRecorder(historyPath)
	if err != nil {
		return err
	}
	defer recorder.Close()
	config := omnistore.Config{
		Monitors: cfg.Monitors, DataTransport: cfg.DataTransport, DialTimeout: 2 * time.Second,
		RequestTimeout: cfg.RequestTimeout, MaxRetries: cfg.MaxRetries,
		ConnectionsPerOSD: cfg.ConnectionsPerOSD,
	}
	var step func(context.Context, int, uint64) error
	switch cfg.PoolMode {
	case "immutable":
		client, err := omnistore.NewNative(config)
		if err != nil {
			return err
		}
		defer client.Close()
		step = func(ctx context.Context, worker int, sequence uint64) error {
			return immutabletraffic.Step(ctx, client, recorder, cfg.PoolID, worker, sequence)
		}
	case "mutable":
		client, err := omnistore.New(config)
		if err != nil {
			return err
		}
		defer client.Close()
		step = func(ctx context.Context, worker int, sequence uint64) error {
			return mutabletraffic.Step(ctx, client, recorder, cfg.PoolID, worker, sequence)
		}
	default:
		return fmt.Errorf("unknown pool mode %q", cfg.PoolMode)
	}
	deadlineCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()
	var sequence uint64
	var firstErr error
	var firstErrMu sync.Mutex
	var workers sync.WaitGroup
	for worker := 0; worker < cfg.Workers; worker++ {
		worker := worker
		workers.Add(1)
		go func() {
			defer workers.Done()
			for deadlineCtx.Err() == nil {
				version := atomic.AddUint64(&sequence, 1)
				if err := step(deadlineCtx, worker, version); err != nil {
					if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
						firstErrMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						firstErrMu.Unlock()
					}
					cancel()
					return
				}
				if cfg.Interval > 0 {
					timer := time.NewTimer(cfg.Interval)
					select {
					case <-deadlineCtx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
			}
		}()
	}
	workers.Wait()
	return firstErr
}
