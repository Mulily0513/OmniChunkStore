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
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	omnistore "omnistorage/sdk/go"
)

const perfChunkSize = int(omnistore.MaxChunkSize)

type perfRef struct {
	legacy omnistore.ChunkRef
	native omnistore.NativeChunkRef
}

type perfClient struct {
	legacy omnistore.Client
	native omnistore.NativeClient
}

func (c perfClient) put(ctx context.Context, key string, payload []byte) (perfRef, error) {
	if c.native != nil {
		ref, err := c.native.PutChunk(ctx, 2, payload)
		return perfRef{native: ref}, err
	}
	ref := omnistore.ChunkRef{PoolID: 2, ChunkID: key}
	return perfRef{legacy: ref}, c.legacy.PutChunk(ctx, ref, payload)
}

func (c perfClient) read(ctx context.Context, ref perfRef, offset uint32, buffer []byte) (int, error) {
	if c.native != nil {
		return c.native.ReadAt(ctx, ref.native, offset, buffer)
	}
	return c.legacy.ReadAt(ctx, ref.legacy, offset, buffer)
}

func (c perfClient) remove(ctx context.Context, ref perfRef) error {
	if c.native != nil {
		return c.native.DeleteChunk(ctx, ref.native)
	}
	return c.legacy.Delete(ctx, ref.legacy)
}

type perfWorkload struct {
	name       string
	size       int
	write      bool
	randomized bool
}

func perfInt(t *testing.T, name string, fallback, low, high int) int {
	t.Helper()
	if env := os.Getenv("OMNISTORE_IMMUTABLE_PERF_" + name); env != "" {
		value, err := strconv.Atoi(env)
		if err != nil || value < low || value > high {
			t.Fatalf("%s must be between %d and %d", name, low, high)
		}
		return value
	}
	return fallback
}

func perfDuration(t *testing.T, name string) time.Duration {
	t.Helper()
	if env := os.Getenv("OMNISTORE_IMMUTABLE_PERF_" + name); env != "" {
		value, err := time.ParseDuration(env)
		if err != nil || value < 0 {
			t.Fatalf("invalid %s: %q", name, env)
		}
		return value
	}
	return 0
}

func perfCPU(t *testing.T) time.Duration {
	t.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

func perfOSDCPU(t *testing.T) time.Duration {
	t.Helper()
	if os.Getenv("OMNISTORE_IMMUTABLE_PERF_OSD_PIDS") == "" {
		return 0
	}
	frequency := perfInt(t, "CLK_TCK", 100, 1, 100000)
	var ticks uint64
	for _, pid := range strings.Split(os.Getenv("OMNISTORE_IMMUTABLE_PERF_OSD_PIDS"), ",") {
		if number, err := strconv.Atoi(pid); err != nil || number <= 0 {
			t.Fatalf("invalid OSD PID: %q", pid)
		}
		stat, err := os.ReadFile("/proc/" + pid + "/stat")
		if err != nil {
			t.Fatal(err)
		}
		fields := strings.Fields(string(stat[strings.LastIndexByte(string(stat), ')')+1:]))
		if len(fields) < 13 {
			t.Fatalf("truncated OSD stat: PID %s", pid)
		}
		for _, field := range fields[11:13] {
			value, err := strconv.ParseUint(field, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			ticks += value
		}
	}
	return time.Duration(ticks) * time.Second / time.Duration(frequency)
}

func TestImmutablePerformanceMatrix(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_PERF") != "1" {
		t.Skip("requires an isolated three-replica immutable pool with ID 2")
	}
	operations := perfInt(t, "OPS", 128, 1, 1000000)
	batchSize := perfInt(t, "BATCH_OPS", 128, 1, 1024)
	dataset := perfInt(t, "DATASET_MIB", 32, 4, 4096)
	if dataset%4 != 0 {
		t.Fatal("DATASET_MIB must be a multiple of 4")
	}
	repeats := perfInt(t, "REPEAT", 1, 1, 20)
	warmup := perfDuration(t, "WARMUP")
	duration := perfDuration(t, "DURATION")
	concurrency := []int{1, 4, 16, 32, 64}
	if env := os.Getenv("OMNISTORE_IMMUTABLE_PERF_CONCURRENCY"); env != "" {
		concurrency = nil
		for _, field := range strings.Split(env, ",") {
			value, err := strconv.Atoi(field)
			if err != nil || value < 1 || value > 64 {
				t.Fatalf("invalid concurrency: %q", field)
			}
			concurrency = append(concurrency, value)
		}
	}
	for _, workers := range concurrency {
		if operations < workers || batchSize < workers {
			t.Fatal("OPS and BATCH_OPS must be at least the maximum concurrency")
		}
	}
	ctx := context.Background()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	cfg := omnistore.Config{Monitors: immutableMonitors(), DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		DialTimeout: 2 * time.Second, RequestTimeout: 5 * time.Second, MaxRetries: 20}
	legacy, err := omnistore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	waitImmutableReady(t, ctx, legacy)
	client := perfClient{legacy: legacy}
	if os.Getenv("OMNISTORE_IMMUTABLE_PERF_NATIVE") == "1" {
		client.native, err = omnistore.NewNative(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.native.Close()
	}
	prefix := fmt.Sprintf("immutable-perf-%d", time.Now().UnixNano())
	random := rand.New(rand.NewSource(45852))
	payload := make([]byte, perfChunkSize)
	if _, err := random.Read(payload); err != nil {
		t.Fatal(err)
	}
	seed := make([]perfRef, dataset/4)
	for index := range seed {
		seed[index], err = client.put(ctx, fmt.Sprintf("%s-seed-%d", prefix, index), payload)
		if err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, ref := range seed {
			if err := client.remove(ctx, ref); err != nil {
				t.Error(err)
			}
		}
	}()
	t.Logf("native=%t dataset=%d MiB batch=%d op_cap=%d warmup=%s duration=%s repeats=%d",
		client.native != nil, dataset, batchSize, operations, warmup, duration, repeats)
	for _, workload := range []perfWorkload{
		{"read-4KiB-random", 4 << 10, false, true},
		{"read-32KiB-random", 32 << 10, false, true},
		{"read-128KiB-random", 128 << 10, false, true},
		{"read-1MiB", 1 << 20, false, false},
		{"read-4MiB-sequential", perfChunkSize, false, false},
		{"write-4MiB-sequential", perfChunkSize, true, false},
		{"read-4MiB-random", perfChunkSize, false, true},
		{"write-4MiB-random", perfChunkSize, true, true},
	} {
		for _, workers := range concurrency {
			for repeat := 1; repeat <= repeats; repeat++ {
				name := fmt.Sprintf("%s/c%d/r%d", workload.name, workers, repeat)
				t.Run(name, func(t *testing.T) {
					run := func(label string, limit time.Duration, report bool) {
						var samples []time.Duration
						var elapsed, cleanup, sdkCPU, osdCPU time.Duration
						for count := 0; count < operations && (count == 0 || limit == 0 || elapsed < limit); {
							size := batchSize
							if remaining := operations - count; remaining < size {
								size = remaining
							}
							requestPrefix := fmt.Sprintf("%s-%s-%s-%d", prefix, name, label, count)
							batch, active, removed, sdkUsed, osdUsed := runPerfBatch(t, ctx, client, payload, seed, workload,
								random, requestPrefix, count, size, workers)
							if report {
								samples = append(samples, batch...)
							}
							elapsed, cleanup = elapsed+active, cleanup+removed
							sdkCPU, osdCPU = sdkCPU+sdkUsed, osdCPU+osdUsed
							count += len(batch)
						}
						if report {
							reportPerf(t, workload, samples, elapsed, cleanup, sdkCPU, osdCPU)
						}
					}
					if warmup > 0 {
						run("warmup", warmup, false)
					}
					run("measured", duration, true)
				})
			}
		}
	}
}

func runPerfBatch(t *testing.T, ctx context.Context, client perfClient, payload []byte, seed []perfRef, workload perfWorkload,
	random *rand.Rand, prefix string, base, size, workers int) ([]time.Duration, time.Duration, time.Duration, time.Duration, time.Duration) {
	t.Helper()
	references := make([]perfRef, size)
	keys := make([]string, size)
	offsets := make([]uint32, size)
	samples := make([]time.Duration, size)
	errs := make([]error, size)
	order := random.Perm(size)
	for index := range references {
		logical := base + index
		if workload.randomized {
			logical = base + order[index]
		}
		if workload.write {
			keys[index] = fmt.Sprintf("%s/%d", prefix, logical)
		} else {
			block := logical % (perfChunkSize / workload.size)
			if workload.randomized {
				logical = random.Intn(len(seed))
				block = random.Intn(perfChunkSize / workload.size)
			}
			references[index] = seed[logical%len(seed)]
			offsets[index] = uint32(block * workload.size)
		}
	}
	var ready, complete sync.WaitGroup
	ready.Add(workers)
	complete.Add(workers)
	start := make(chan struct{})
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer complete.Done()
			var buffer []byte
			if !workload.write {
				buffer = make([]byte, workload.size)
			}
			ready.Done()
			<-start
			for index := worker; index < size; index += workers {
				started := time.Now()
				if workload.write {
					references[index], errs[index] = client.put(ctx, keys[index], payload)
				} else {
					count, err := client.read(ctx, references[index], offsets[index], buffer)
					errs[index] = err
					if err == nil && count != len(buffer) {
						errs[index] = fmt.Errorf("short read: %d", count)
					}
				}
				samples[index] = time.Since(started)
			}
			if !workload.write && worker < size {
				last := worker + ((size-1-worker)/workers)*workers
				offset := int(offsets[last])
				if errs[last] == nil && !bytes.Equal(buffer, payload[offset:offset+len(buffer)]) {
					errs[last] = fmt.Errorf("read content mismatch at offset %d", offset)
				}
			}
		}(worker)
	}
	ready.Wait()
	osdStart := perfOSDCPU(t)
	cpuStart := perfCPU(t)
	started := time.Now()
	close(start)
	complete.Wait()
	elapsed := time.Since(started)
	cpu := perfCPU(t) - cpuStart
	osdCPU := perfOSDCPU(t) - osdStart
	var cleanup time.Duration
	if workload.write {
		started := time.Now()
		for index, ref := range references {
			if errs[index] == nil {
				errs[index] = client.remove(ctx, ref)
			}
		}
		cleanup = time.Since(started)
	}
	for index, err := range errs {
		if err != nil {
			t.Fatalf("operation %d: %v", base+index, err)
		}
	}
	return samples, elapsed, cleanup, cpu, osdCPU
}

func reportPerf(t *testing.T, workload perfWorkload, samples []time.Duration, elapsed, cleanup, cpu, osdCPU time.Duration) {
	t.Helper()
	var total time.Duration
	for _, sample := range samples {
		total += sample
	}
	sort.Slice(samples, func(first, second int) bool { return samples[first] < samples[second] })
	percentile := func(value float64) time.Duration {
		return samples[int(math.Ceil(value*float64(len(samples))))-1]
	}
	longTail := "insufficient_samples"
	if len(samples) >= 10000 {
		longTail = percentile(.999).String()
	}
	iops := float64(len(samples)) / elapsed.Seconds()
	t.Logf("ops=%d active=%s cleanup=%s SDK_CPU=%s OSD_CPU=%s IOPS=%.1f MiB/s=%.1f IOPS_with_cleanup=%.1f avg=%s p50=%s p95=%s p99=%s p99.9=%s",
		len(samples), elapsed, cleanup, cpu, osdCPU, iops, iops*float64(workload.size)/(1<<20),
		float64(len(samples))/(elapsed+cleanup).Seconds(), total/time.Duration(len(samples)), percentile(.5), percentile(.95), percentile(.99), longTail)
}
