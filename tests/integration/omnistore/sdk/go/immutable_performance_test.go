//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

func TestImmutablePerformanceMatrix(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_PERF") != "1" {
		t.Skip("requires an isolated three-replica immutable pool with ID 2")
	}
	operations := 128
	if setting := os.Getenv("OMNISTORE_IMMUTABLE_PERF_OPS"); setting != "" {
		var err error
		operations, err = strconv.Atoi(setting)
		if err != nil || operations < 64 {
			t.Fatal("OMNISTORE_IMMUTABLE_PERF_OPS must be at least 64")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	client, err := omnistore.New(omnistore.Config{
		Monitors: immutableMonitors(), DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		DialTimeout: 2 * time.Second, RequestTimeout: 5 * time.Second, MaxRetries: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	waitImmutableReady(t, ctx, client)
	const chunkSize = int(omnistore.MaxChunkSize)
	prefix := fmt.Sprintf("immutable-perf-%d", time.Now().UnixNano())
	random := rand.New(rand.NewSource(45852))
	payload := make([]byte, chunkSize)
	if _, err := random.Read(payload); err != nil {
		t.Fatal(err)
	}
	seed := make([]omnistore.ChunkRef, 8)
	for index := range seed {
		seed[index] = omnistore.ChunkRef{PoolID: 2, ChunkID: fmt.Sprintf("%s-seed-%d", prefix, index)}
		if err := client.PutChunk(ctx, seed[index], payload); err != nil {
			t.Fatal(err)
		}
	}
	for _, workload := range []struct {
		name       string
		size       int
		write      bool
		randomized bool
	}{
		{"read-4KiB-random", 4 << 10, false, true},
		{"read-32KiB-random", 32 << 10, false, true},
		{"read-128KiB-random", 128 << 10, false, true},
		{"read-1MiB", 1 << 20, false, false},
		{"read-4MiB-sequential", chunkSize, false, false},
		{"write-4MiB-sequential", chunkSize, true, false},
		{"read-4MiB-random", chunkSize, false, true},
		{"write-4MiB-random", chunkSize, true, true},
	} {
		for _, concurrency := range []int{1, 4, 16, 32, 64} {
			name := fmt.Sprintf("%s/c%d", workload.name, concurrency)
			t.Run(name, func(t *testing.T) {
				references := make([]omnistore.ChunkRef, operations)
				offsets := make([]uint32, operations)
				order := random.Perm(operations)
				var samples = make([]time.Duration, operations)
				errs := make([]error, operations)
				for index := range references {
					logical := index
					if workload.randomized {
						logical = order[index]
					}
					if workload.write {
						references[index] = omnistore.ChunkRef{PoolID: 2, ChunkID: fmt.Sprintf("%s-%s/%d", prefix, name, logical)}
					} else {
						references[index] = seed[logical%len(seed)]
						block := logical % (chunkSize / workload.size)
						if workload.randomized {
							block = random.Intn(chunkSize / workload.size)
						}
						offsets[index] = uint32(block * workload.size)
					}
				}
				var ready, complete sync.WaitGroup
				ready.Add(concurrency)
				complete.Add(concurrency)
				start := make(chan struct{})
				completed := make([]time.Time, concurrency)
				for worker := 0; worker < concurrency; worker++ {
					go func(worker int) {
						defer complete.Done()
						var buffer []byte
						if !workload.write {
							buffer = make([]byte, workload.size)
						}
						ready.Done()
						<-start
						for index := worker; index < operations; index += concurrency {
							started := time.Now()
							if workload.write {
								errs[index] = client.PutChunk(ctx, references[index], payload)
							} else {
								count, err := client.ReadAt(ctx, references[index], offsets[index], buffer)
								errs[index] = err
								if err == nil && count != len(buffer) {
									errs[index] = fmt.Errorf("short read: %d", count)
								}
							}
							completed[worker] = time.Now()
							samples[index] = completed[worker].Sub(started)
						}
						if !workload.write {
							last := worker + ((operations-1-worker)/concurrency)*concurrency
							offset := int(offsets[last])
							if errs[last] == nil && !bytes.Equal(buffer, payload[offset:offset+len(buffer)]) {
								errs[last] = fmt.Errorf("read content mismatch at offset %d", offset)
							}
						}
					}(worker)
				}
				ready.Wait()
				started := time.Now()
				close(start)
				complete.Wait()
				var elapsed, total time.Duration
				for _, stopped := range completed {
					if duration := stopped.Sub(started); duration > elapsed {
						elapsed = duration
					}
				}
				for index, err := range errs {
					if err != nil {
						t.Fatalf("operation %d: %v", index, err)
					}
					total += samples[index]
				}
				sort.Slice(samples, func(first, second int) bool { return samples[first] < samples[second] })
				percentile := func(value float64) time.Duration {
					return samples[int(math.Ceil(value*float64(operations)))-1]
				}
				iops := float64(operations) / elapsed.Seconds()
				t.Logf("ops=%d IOPS=%.1f MiB/s=%.1f avg=%s p50=%s p95=%s p99=%s p99.9=%s", operations, iops,
					iops*float64(workload.size)/(1<<20), total/time.Duration(operations),
					percentile(.5), percentile(.95), percentile(.99), percentile(.999))
				if workload.write {
					for _, ref := range references {
						if err := client.Delete(ctx, ref); err != nil {
							t.Fatal(err)
						}
					}
				}
			})
		}
	}
	for _, ref := range seed {
		if err := client.Delete(ctx, ref); err != nil {
			t.Fatal(err)
		}
	}
}
