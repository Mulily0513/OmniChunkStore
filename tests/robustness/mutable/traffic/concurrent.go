package traffic

import (
	"context"
	"fmt"
	"sync"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
	"omnistorage/tests/robustness/mutable/model"
)

func Concurrent(ctx context.Context, config omnistore.Config, pool uint64, seed int64, recorder *history.Recorder) error {
	var clients [3]omnistore.ChunkStore
	for index := range clients {
		client, err := omnistore.New(config)
		if err != nil {
			return err
		}
		clients[index] = client
		defer client.Close()
	}
	for _, overlap := range []bool{false, true} {
		provenOverlap := false
		for round := 0; round < 3 && !provenOverlap; round++ {
			ref := omnistore.ChunkRef{PoolID: pool, ChunkID: fmt.Sprintf("robustness/concurrent-%t-%d", overlap, round)}
			initial := history.SeededPayload(128*1024, seed)
			initOperation := concurrentIO(ctx, clients[0], ref, 0, 0, initial, &seed, "init")
			if err := recorder.Append(initOperation); err != nil {
				return err
			}
			if initOperation.Status != history.Success {
				return fmt.Errorf("concurrent fixture initialization: %s", initOperation.Error)
			}
			var operations [3]history.Operation
			var workers sync.WaitGroup
			start := make(chan struct{})
			for index := range clients {
				index := index
				workers.Add(1)
				go func() {
					defer workers.Done()
					if index == 2 {
						data := make([]byte, len(initial))
						<-start
						operations[index] = concurrentIO(ctx, clients[index], ref, index, 0, data, nil, "observe")
						return
					}
					writeSeed := seed + int64(index) + 1
					data := history.SeededPayload(32*1024, writeSeed)
					offset := uint32((index+1)*32*1024 + 11)
					if overlap && index == 1 {
						offset -= 16 * 1024
					}
					<-start
					operations[index] = concurrentIO(ctx, clients[index], ref, index, offset, data, &writeSeed, fmt.Sprintf("writer-%d", index))
				}()
			}
			close(start)
			workers.Wait()
			for _, op := range operations {
				if err := recorder.Append(op); err != nil {
					return err
				}
				if op.Status != history.Success {
					return fmt.Errorf("concurrent request %s: %s", op.ID, op.Error)
				}
			}
			final := concurrentIO(ctx, clients[2], ref, 2, 0, make([]byte, len(initial)), nil, "final")
			if err := recorder.Append(final); err != nil {
				return err
			}
			if final.Status != history.Success {
				return fmt.Errorf("concurrent final read: %s", final.Error)
			}
			if err := model.CheckConcurrent(initial, operations[:], final.SHA256); err != nil {
				return fmt.Errorf("%s: %w", ref.ChunkID, err)
			}
			provenOverlap = operations[0].StartedAt < operations[1].FinishedAt && operations[1].StartedAt < operations[0].FinishedAt
		}
		if !provenOverlap {
			return fmt.Errorf("no concurrent writes observed in the overlap=%t fixture", overlap)
		}
	}
	return nil
}

func concurrentIO(ctx context.Context, client omnistore.ChunkStore, ref omnistore.ChunkRef, worker int, offset uint32, data []byte, seed *int64, label string) history.Operation {
	op := history.Operation{ID: ref.ChunkID + "/" + label, ObjectID: ref.ChunkID, PoolID: ref.PoolID,
		Worker: worker, Offset: offset, Size: len(data), PayloadSeed: seed, Status: history.Success}
	var n int
	var err error
	if seed != nil {
		op.Type, op.SHA256 = "write", digest(data)
		op.StartedAt = time.Now().UnixNano()
		n, err = client.WriteAt(ctx, ref, offset, data)
		op.FinishedAt = time.Now().UnixNano()
	} else {
		op.Type = "read"
		op.StartedAt = time.Now().UnixNano()
		n, err = client.ReadAt(ctx, ref, offset, data)
		op.FinishedAt = time.Now().UnixNano()
		if n >= 0 && n <= len(data) {
			op.SHA256 = digest(data[:n])
		}
	}
	history.RecordCount(&op, n, len(data), err, seed != nil)
	return op
}
