package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/model"
)

type workloadConfig struct {
	Monitors       []string
	PoolID         uint64
	Duration       time.Duration
	Workers        int
	Interval       time.Duration
	RequestTimeout time.Duration
	MaxRetries     int
}

func runWorkload(ctx context.Context, cfg workloadConfig, historyPath string) error {
	client, err := omnistore.New(omnistore.Config{
		Monitors:       cfg.Monitors,
		DialTimeout:    2 * time.Second,
		RequestTimeout: cfg.RequestTimeout,
		MaxRetries:     cfg.MaxRetries,
	})
	if err != nil {
		return fmt.Errorf("create OmniStore client: %w", err)
	}
	defer client.Close()

	recorder, err := newHistoryRecorder(historyPath)
	if err != nil {
		return err
	}
	defer recorder.close()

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
			objectID := fmt.Sprintf("robustness/object-%03d", worker)
			for deadlineCtx.Err() == nil {
				version := atomic.AddUint64(&sequence, 1)
				payload := []byte(fmt.Sprintf("object=%s version=%020d", objectID, version))
				if err := runWriteAndRead(deadlineCtx, client, recorder, cfg.PoolID, worker, objectID, payload, version); err != nil {
					if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
						firstErrMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						firstErrMu.Unlock()
					}
					return
				}
				if cfg.Interval > 0 {
					timer := time.NewTimer(cfg.Interval)
					select {
					case <-deadlineCtx.Done():
						if !timer.Stop() {
							<-timer.C
						}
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

func runWriteAndRead(ctx context.Context, client omnistore.Client, recorder *historyRecorder, poolID uint64, worker int, objectID string, payload []byte, version uint64) error {
	requestID := fmt.Sprintf("w-%d-%d", worker, version)
	started := time.Now().UnixNano()
	ref := omnistore.ChunkRef{PoolID: poolID, ChunkID: objectID}
	n, err := client.WriteAt(ctx, ref, 0, payload)
	finished := time.Now().UnixNano()
	operation := model.Operation{
		ID: requestID, Worker: worker, Type: "write", ObjectID: objectID,
		Offset: 0, Size: len(payload), SHA256: sha256Hex(payload),
		StartedAt: started, FinishedAt: finished,
	}
	if err != nil || n != len(payload) {
		operation.Status = "error"
		if err != nil {
			operation.Error = err.Error()
		} else {
			operation.Error = fmt.Sprintf("short write: got %d want %d", n, len(payload))
		}
		if recordErr := recorder.append(operation); recordErr != nil {
			return fmt.Errorf("record write failure: %w", recordErr)
		}
		// A request can fail while an OSD is being isolated. The post-recovery
		// validator reconciles only writes acknowledged by the SDK.
		return nil
	}
	operation.Status = "success"
	if err := recorder.append(operation); err != nil {
		return fmt.Errorf("record successful write: %w", err)
	}

	readStarted := time.Now().UnixNano()
	readBuffer := make([]byte, len(payload))
	readN, readErr := client.ReadAt(ctx, ref, 0, readBuffer)
	readFinished := time.Now().UnixNano()
	readOperation := model.Operation{
		ID: fmt.Sprintf("r-%d-%d", worker, version), Worker: worker, Type: "read", ObjectID: objectID,
		Offset: 0, Size: readN, SHA256: sha256Hex(readBuffer[:max(0, readN)]),
		StartedAt: readStarted, FinishedAt: readFinished,
	}
	if readErr != nil || readN != len(payload) {
		readOperation.Status = "error"
		if readErr != nil {
			readOperation.Error = readErr.Error()
		} else {
			readOperation.Error = fmt.Sprintf("short read: got %d want %d", readN, len(payload))
		}
		_ = recorder.append(readOperation)
		return nil
	}
	if string(readBuffer) != string(payload) {
		return fmt.Errorf("read-after-write mismatch for %s", objectID)
	}
	readOperation.Status = "success"
	return recorder.append(readOperation)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
