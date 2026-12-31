package traffic

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
)

type Worker struct {
	index  int
	random *rand.Rand
	object uint64
	step   uint64
}

func NewWorker(index int, seed int64) *Worker {
	return &Worker{index: index, random: rand.New(rand.NewSource(seed + int64(index)*104729))}
}

func (worker *Worker) Step(ctx context.Context, client omnistore.ChunkStore, recorder *history.Recorder, poolID uint64, version uint64) error {
	objectID := fmt.Sprintf("robustness/active-%03d-%06d", worker.index, worker.object)
	ref := omnistore.ChunkRef{PoolID: poolID, ChunkID: objectID}
	if worker.step == 128 {
		started := time.Now().UnixNano()
		err := client.Delete(ctx, ref)
		op := history.Operation{
			ID: fmt.Sprintf("d-%d-%d", worker.index, version), Worker: worker.index, PoolID: poolID, Type: "delete", ObjectID: objectID,
			StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: history.Success,
		}
		if err != nil {
			history.RecordError(&op, err, true)
		}
		if op.Status == history.Success || op.Status == history.Unknown {
			worker.object++
			worker.step = 0
		}
		return recorder.Append(op)
	}
	objectSize := 64 * 1024
	if worker.object == 0 {
		objectSize = int(omnistore.MaxChunkSize)
	}
	offset, size := worker.writeRange(objectSize)
	seed := worker.random.Int63()
	payload := history.SeededPayload(size, seed)
	started := time.Now().UnixNano()
	n, err := client.WriteAt(ctx, ref, uint32(offset), payload)
	op := history.Operation{
		ID: fmt.Sprintf("w-%d-%d", worker.index, version), Worker: worker.index, PoolID: poolID, Type: "write", ObjectID: objectID,
		Offset: uint32(offset), Size: len(payload), SHA256: digest(payload), PayloadSeed: &seed, StartedAt: started, FinishedAt: time.Now().UnixNano(),
		Status: "success",
	}
	history.RecordCount(&op, n, len(payload), err, true)
	if err := recorder.Append(op); err != nil {
		return err
	}
	if op.Status == history.Unknown {
		worker.object++
		worker.step = 0
	}
	if op.Status != history.Success {
		return nil
	}
	worker.step++
	readStart := offset - 17
	if readStart < 0 {
		readStart = 0
	}
	readEnd := offset + len(payload) + 19
	if readEnd > objectSize {
		readEnd = objectSize
	}
	if readEnd-readStart > 64*1024 {
		readStart = offset + worker.random.Intn(readEnd-offset-4096+1)
		readEnd = readStart + 4096
	}
	started = time.Now().UnixNano()
	buf := make([]byte, readEnd-readStart)
	n, err = client.ReadAt(ctx, ref, uint32(readStart), buf)
	read := history.Operation{
		ID: fmt.Sprintf("r-%d-%d", worker.index, version), Worker: worker.index, PoolID: poolID, Type: "read", ObjectID: objectID,
		Offset: uint32(readStart), Size: len(buf), StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: "success",
	}
	if n >= 0 && n <= len(buf) {
		read.SHA256 = digest(buf[:n])
	}
	history.RecordCount(&read, n, len(buf), err, false)
	return recorder.Append(read)
}

func (worker *Worker) writeRange(objectSize int) (int, int) {
	if worker.step == 0 {
		return 0, objectSize
	}
	switch worker.step {
	case 1:
		if objectSize >= 1024*1024 {
			return 0, 1024 * 1024
		}
		return 0, objectSize
	case 2:
		return objectSize/2 - 32*1024, 64 * 1024
	case 3:
		return 32*1024 - 127, 32 * 1024
	case 4:
		return objectSize - 8192, 4096
	case 5:
		return objectSize - 4096, 4096
	default:
		return worker.random.Intn(objectSize - 4096 + 1), 4096
	}
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
