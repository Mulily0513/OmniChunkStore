package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
	immutabletraffic "omnistorage/tests/robustness/immutable/traffic"
)

func seedDataset(ctx context.Context, config omnistore.Config, poolMode, dataset string, pool uint64, count int, path, baselineKeys string) error {
	var keys []string
	if baselineKeys != "" {
		if poolMode != "mutable" || dataset != "baseline" {
			return fmt.Errorf("baseline keys are only supported for Mutable baseline")
		}
		contents, err := os.ReadFile(baselineKeys)
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, line := range strings.Split(strings.TrimSuffix(string(contents), "\n"), "\n") {
			fields := strings.Split(line, "\t")
			if len(fields) != 2 || !strings.HasPrefix(fields[1], "robustness/baseline-") || seen[fields[1]] {
				return fmt.Errorf("invalid Mutable baseline key row %q", line)
			}
			seen[fields[1]] = true
			keys = append(keys, fields[1])
		}
		count = len(keys)
	}
	recorder, err := history.NewRecorder(path)
	if err != nil {
		return err
	}
	defer recorder.Close()
	if poolMode != "immutable" && dataset == "delete" {
		return fmt.Errorf("delete target dataset is only supported for Immutable pools")
	}
	if poolMode == "immutable" {
		client, err := omnistore.NewNative(config)
		if err != nil {
			return err
		}
		defer client.Close()
		for worker := 0; worker < count; worker++ {
			if dataset == "baseline" || dataset == "delete" {
				seedBase := int64(1)
				if dataset == "delete" {
					seedBase = 10001
				}
				payload := make([]byte, 64*1024)
				_, _ = rand.New(rand.NewSource(int64(worker) + seedBase)).Read(payload)
				started := time.Now().UnixNano()
				ref, putErr := client.PutChunk(ctx, pool, payload)
				op := history.Operation{ID: fmt.Sprintf("%s-put-%d", dataset, worker), Worker: worker, PoolID: pool,
					Type: "put", Size: len(payload), SHA256: datasetDigest(payload), Data: payload,
					StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: history.Success}
				if ref.ChunkID != 0 {
					op.ObjectID = strconv.FormatUint(uint64(ref.ChunkID), 10)
				}
				if putErr != nil {
					history.RecordError(&op, putErr, true)
				} else if ref.ChunkID == 0 || ref.PoolID != pool {
					op.Status, op.ErrorClass, op.Error = history.Mismatch, "data-mismatch", "Put returned an invalid ChunkRef"
				}
				if err := recorder.Append(op); err != nil {
					return err
				}
				if op.Status != history.Success {
					return fmt.Errorf("%s failed: %s", op.ID, op.Error)
				}
				continue
			}
			sequence := uint64(worker)*4 + 1
			if worker == count-1 {
				sequence += 3
			}
			if err := immutabletraffic.Step(ctx, client, recorder, pool, worker, sequence); err != nil {
				return err
			}
		}
	} else {
		client, err := omnistore.New(config)
		if err != nil {
			return err
		}
		defer client.Close()
		for worker := 0; worker < count; worker++ {
			object := fmt.Sprintf("robustness/%s-%03d", dataset, worker)
			if len(keys) != 0 {
				object = keys[worker]
			}
			data := []byte(fmt.Sprintf("%s worker=%03d", dataset, worker))
			var payloadSeed *int64
			if dataset == "baseline" {
				seed := int64(worker) + 1
				data = history.SeededPayload(64*1024, seed)
				payloadSeed = &seed
			}
			ref := omnistore.ChunkRef{PoolID: pool, ChunkID: object}
			started := time.Now().UnixNano()
			n, err := client.WriteAt(ctx, ref, 0, data)
			op := history.Operation{ID: object, Worker: worker, PoolID: pool, Type: "write", ObjectID: object,
				Size: len(data), SHA256: datasetDigest(data), PayloadSeed: payloadSeed, StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: history.Success}
			history.RecordCount(&op, n, len(data), err, true)
			if err := recorder.Append(op); err != nil {
				return err
			}
			if op.Status != history.Success {
				return fmt.Errorf("%s seed failed for %s: %s", dataset, object, op.Error)
			}
			if dataset == "recovery" {
				readback := make([]byte, len(data))
				started := time.Now().UnixNano()
				n, err := client.ReadAt(ctx, ref, 0, readback)
				read := history.Operation{ID: "read-" + object, Worker: worker, PoolID: pool, Type: "read", ObjectID: object,
					Size: len(readback), SHA256: datasetDigest(readback), ExpectedSHA256: op.SHA256,
					StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: history.Success}
				history.RecordCount(&read, n, len(data), err, false)
				if read.Status == history.Success && read.SHA256 != read.ExpectedSHA256 {
					read.Status, read.ErrorClass, read.Error = history.Mismatch, "data-mismatch", "recovery read differs from acknowledged write"
				}
				if err := recorder.Append(read); err != nil {
					return err
				}
				if read.Status != history.Success {
					return fmt.Errorf("recovery read %s: %s", object, read.Error)
				}
			}
			if dataset == "recovery" && worker == count-1 {
				started := time.Now().UnixNano()
				if err := client.Delete(ctx, ref); err != nil {
					return fmt.Errorf("recovery delete %s: %w", ref.ChunkID, err)
				}
				deleted := history.Operation{ID: "delete-" + object, Worker: worker, PoolID: pool, Type: "delete",
					ObjectID: object, StartedAt: started, FinishedAt: time.Now().UnixNano(), Status: history.Success}
				if err := recorder.Append(deleted); err != nil {
					return err
				}
			}
		}
	}
	operations, err := history.ReadHistory(path)
	if err != nil {
		return err
	}
	refs, err := datasetRefs(operations, pool)
	if err != nil {
		return err
	}
	if len(refs) != count {
		return fmt.Errorf("%s has %d acknowledged objects, expected %d", dataset, len(refs), count)
	}
	return nil
}

func datasetRefs(operations []history.Operation, pool uint64) ([]history.Operation, error) {
	refs := make([]history.Operation, 0, len(operations))
	for _, op := range operations {
		if op.PoolID == pool && op.Type == "stat-deleted" && op.Status == history.Rejected && op.ExpectedError {
			continue
		}
		if op.PoolID != pool || op.Status != history.Success {
			return nil, fmt.Errorf("invalid seed operation %s: %s %s", op.ID, op.Status, op.Error)
		}
		if op.Type == "write" || op.Type == "put" {
			refs = append(refs, op)
		}
	}
	if len(refs) == 0 {
		return nil, fmt.Errorf("dataset has no acknowledged objects")
	}
	return refs, nil
}

type datasetReader func(context.Context, history.Operation, uint32, []byte) (int, error)

func observeBaseline(ctx context.Context, recorder *history.Recorder, original history.Operation, seq, round uint64, read datasetReader) error {
	offset, size, expected := baselineRange(original, round)
	data := make([]byte, size)
	started := time.Now().UnixNano()
	n, err := read(ctx, original, uint32(offset), data)
	op := history.Operation{ID: fmt.Sprintf("baseline-read-%d", seq), PoolID: original.PoolID, Type: "read", ObjectID: original.ObjectID,
		Offset: uint32(offset), Size: size, StartedAt: started, FinishedAt: time.Now().UnixNano(), ExpectedSHA256: expected, Status: history.Success}
	history.RecordCount(&op, n, len(data), err, false)
	if errors.Is(err, omnistore.ErrNotFound) || errors.Is(err, omnistore.ErrCorrupt) {
		op.Status, op.ErrorClass = history.Mismatch, "data-mismatch"
	}
	if op.Status == history.Success {
		op.SHA256 = datasetDigest(data)
		if op.SHA256 != expected {
			op.Status, op.ErrorClass, op.Error = history.Mismatch, "data-mismatch", "baseline data differs from acknowledged write"
		}
	}
	if err := recorder.Append(op); err != nil {
		return err
	}
	if op.Status == history.Mismatch {
		return fmt.Errorf("baseline read %s: %s", op.ObjectID, op.Error)
	}
	return nil
}

func baselineRange(original history.Operation, round uint64) (int, int, string) {
	const checksumBlock = 32 * 1024
	if original.Type != "put" || len(original.Data) != original.Size || original.Size <= checksumBlock+512 {
		return 0, original.Size, original.SHA256
	}
	offset, size := 0, 1024
	switch round % 4 {
	case 0:
		return 0, original.Size, original.SHA256
	case 2:
		offset = original.Size - size
	case 3:
		offset = checksumBlock - size/2
	}
	return offset, size, datasetDigest(original.Data[offset : offset+size])
}

func datasetDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func nativeRef(op history.Operation) (omnistore.NativeChunkRef, error) {
	id, err := strconv.ParseUint(op.ObjectID, 10, 64)
	if err != nil || id == 0 {
		return omnistore.NativeChunkRef{}, fmt.Errorf("invalid dataset ChunkID %q", op.ObjectID)
	}
	return omnistore.NativeChunkRef{PoolID: op.PoolID, ChunkID: omnistore.ChunkID(id)}, nil
}
