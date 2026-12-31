package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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
	BaselinePath      string
	DeleteTargetsPath string
	DeleteHistoryPath string
	TimelinePath      string
	DeleteInterval    time.Duration
	Seed              int64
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
	var baselineRead datasetReader
	var immutableClient omnistore.NativeClient
	switch cfg.PoolMode {
	case "immutable":
		client, err := omnistore.NewNative(config)
		if err != nil {
			return err
		}
		defer client.Close()
		immutableClient = client
		baselineRead = func(ctx context.Context, op history.Operation, offset uint32, dst []byte) (int, error) {
			ref, err := nativeRef(op)
			if err != nil {
				return 0, err
			}
			return client.ReadAt(ctx, ref, offset, dst)
		}
		step = func(ctx context.Context, worker int, sequence uint64) error {
			return immutabletraffic.Step(ctx, client, recorder, cfg.PoolID, worker, sequence)
		}
	case "mutable":
		client, err := omnistore.New(config)
		if err != nil {
			return err
		}
		defer client.Close()
		baselineRead = func(ctx context.Context, op history.Operation, offset uint32, dst []byte) (int, error) {
			return client.ReadAt(ctx, omnistore.ChunkRef{PoolID: op.PoolID, ChunkID: op.ObjectID}, offset, dst)
		}
		mutableWorkers := make([]*mutabletraffic.Worker, cfg.Workers)
		for worker := range mutableWorkers {
			mutableWorkers[worker] = mutabletraffic.NewWorker(worker, cfg.Seed)
		}
		step = func(ctx context.Context, worker int, sequence uint64) error {
			return mutableWorkers[worker].Step(ctx, client, recorder, cfg.PoolID, sequence)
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
	stop := func(err error) {
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancel()
	}
	if cfg.BaselinePath != "" {
		operations, err := history.ReadHistory(cfg.BaselinePath)
		if err != nil {
			return err
		}
		refs, err := datasetRefs(operations, cfg.PoolID)
		if err != nil {
			return err
		}
		baselineRecorder, err := history.NewRecorder(filepath.Join(filepath.Dir(historyPath), "baseline-reads.jsonl"))
		if err != nil {
			return err
		}
		defer baselineRecorder.Close()
		workers.Add(1)
		go func() {
			defer workers.Done()
			ticker := time.NewTicker(150 * time.Millisecond)
			defer ticker.Stop()
			count := uint64(len(refs))
			for seq := uint64(0); deadlineCtx.Err() == nil; seq++ {
				if err := observeBaseline(deadlineCtx, baselineRecorder, refs[seq%count], seq, seq/count, baselineRead); err != nil {
					stop(err)
					return
				}
				select {
				case <-deadlineCtx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	if cfg.PoolMode == "immutable" && cfg.DeleteTargetsPath != "" {
		if cfg.DeleteHistoryPath == "" {
			return fmt.Errorf("delete history path is required when delete targets are configured")
		}
		targetOps, err := history.ReadHistory(cfg.DeleteTargetsPath)
		if err != nil {
			return fmt.Errorf("read delete targets: %w", err)
		}
		targetRefs, err := datasetRefs(targetOps, cfg.PoolID)
		if err != nil {
			return fmt.Errorf("resolve delete targets: %w", err)
		}
		deleteRecorder, err := history.NewRecorder(cfg.DeleteHistoryPath)
		if err != nil {
			return err
		}
		defer deleteRecorder.Close()
		deleteInterval := cfg.DeleteInterval
		if deleteInterval <= 0 {
			deleteInterval = 200 * time.Millisecond
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			if cfg.TimelinePath != "" {
				for deadlineCtx.Err() == nil {
					if raw, err := os.ReadFile(cfg.TimelinePath); err == nil && strings.Contains(string(raw), `"phase":"fault-active"`) {
						break
					}
					timer := time.NewTimer(50 * time.Millisecond)
					select {
					case <-deadlineCtx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
			}
			count := uint64(len(targetRefs))
			deleteWorkerID := cfg.Workers
			for seq := uint64(0); deadlineCtx.Err() == nil; seq++ {
				target := targetRefs[seq%count]
				ref, err := nativeRef(target)
				if err != nil {
					stop(err)
					return
				}
				_, err = immutabletraffic.DeleteStep(deadlineCtx, immutableClient, deleteRecorder, cfg.PoolID, deleteWorkerID, seq+1, ref, target.ObjectID)
				if err != nil {
					if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
						stop(err)
					}
					return
				}
				timer := time.NewTimer(deleteInterval)
				select {
				case <-deadlineCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		}()
	}
	for worker := 0; worker < cfg.Workers; worker++ {
		worker := worker
		workers.Add(1)
		go func() {
			defer workers.Done()
			for deadlineCtx.Err() == nil {
				version := atomic.AddUint64(&sequence, 1)
				if err := step(deadlineCtx, worker, version); err != nil {
					if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
						stop(err)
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
