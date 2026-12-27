//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	omnistore "omnistorage/sdk/go"
)

const perfChunkSize = int(omnistore.MaxChunkSize)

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

type perfBdevBytes struct {
	Read  uint64 `json:"bytes_read"`
	Write uint64 `json:"bytes_written"`
}

type perfBatchOptions struct {
	bdevSockets []string
	rdmaPort    perfRDMAPort
	memory      bool
	pageReader  omnistore.NativePageLeaseClient
}

type perfBatchCounters struct {
	bdev                         perfBdevBytes
	rdma                         perfRDMACounts
	allocations, allocBytes      uint64
	sdkRSSHighKiB                uint64
	nativeLeases, fallbackLeases int
	slotUnavailable              int
}

func (totals *perfBatchCounters) sampleRSS(t *testing.T) {
	if current := perfRSS(t); current > totals.sdkRSSHighKiB {
		totals.sdkRSSHighKiB = current
	}
}

func perfRSS(t *testing.T) uint64 {
	t.Helper()
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(status), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) == 3 && fields[2] == "kB" {
				if kib, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
					return kib
				}
			}
			break
		}
	}
	t.Fatal("missing SDK VmRSS in /proc/self/status")
	return 0
}

type perfRDMAPort struct {
	tx, rx string
	unit   string
	scale  uint64
}

func newPerfRDMAPort(t *testing.T, port string) perfRDMAPort {
	t.Helper()
	if port == "" {
		return perfRDMAPort{}
	}
	for _, candidate := range []perfRDMAPort{
		{filepath.Join(port, "counters/port_xmit_data"), filepath.Join(port, "counters/port_rcv_data"), "bytes", 4},
		{filepath.Join(port, "hw_counters/sent_pkts"), filepath.Join(port, "hw_counters/rcvd_pkts"), "packets", 1},
	} {
		_, txErr := os.Stat(candidate.tx)
		_, rxErr := os.Stat(candidate.rx)
		if txErr == nil && rxErr == nil {
			return candidate
		}
		if !os.IsNotExist(txErr) || !os.IsNotExist(rxErr) {
			t.Fatalf("incomplete RDMA %s counters at %s: tx=%v rx=%v", candidate.unit, port, txErr, rxErr)
		}
	}
	t.Fatalf("no supported RDMA port counters at %s", port)
	return perfRDMAPort{}
}

type perfRDMACounts struct{ tx, rx uint64 }

func (port perfRDMAPort) snapshot(t *testing.T) perfRDMACounts {
	t.Helper()
	if port.unit == "" {
		return perfRDMACounts{}
	}
	read := func(path string) uint64 {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		value, err := strconv.ParseUint(strings.TrimSpace(string(body)), 10, 64)
		if err != nil {
			t.Fatalf("read RDMA counter %s: %v", path, err)
		}
		return value
	}
	return perfRDMACounts{tx: read(port.tx), rx: read(port.rx)}
}

func TestPerfRDMAPortCounterUnits(t *testing.T) {
	root := t.TempDir()
	write := func(relative, value string) {
		t.Helper()
		path := filepath.Join(root, relative)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("hw_counters/sent_pkts", "100")
	write("hw_counters/rcvd_pkts", "200")
	port := newPerfRDMAPort(t, root)
	if counts := port.snapshot(t); port.unit != "packets" || port.scale != 1 || counts != (perfRDMACounts{tx: 100, rx: 200}) {
		t.Fatalf("unexpected packet counters: port=%+v counts=%+v", port, counts)
	}
	write("counters/port_xmit_data", "500")
	write("counters/port_rcv_data", "600")
	port = newPerfRDMAPort(t, root)
	if counts := port.snapshot(t); port.unit != "bytes" || port.scale != 4 || counts != (perfRDMACounts{tx: 500, rx: 600}) {
		t.Fatalf("unexpected 4-byte word counters: port=%+v counts=%+v", port, counts)
	}
}

func perfBdevSnapshot(t *testing.T, sockets []string) []perfBdevBytes {
	t.Helper()
	if len(sockets) == 0 {
		return nil
	}
	result := make([]perfBdevBytes, len(sockets))
	for index, socket := range sockets {
		value, err := perfBdevStat(socket)
		if err != nil {
			t.Fatalf("SPDK iostat on %s: %v", socket, err)
		}
		result[index] = value
	}
	return result
}

func perfBdevStat(socket string) (perfBdevBytes, error) {
	conn, err := net.DialTimeout("unix", socket, time.Second)
	if err != nil {
		return perfBdevBytes{}, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return perfBdevBytes{}, err
	}
	if _, err := fmt.Fprintln(conn, `{"jsonrpc":"2.0","id":1,"method":"bdev_get_iostat"}`); err != nil {
		return perfBdevBytes{}, err
	}
	var reply struct {
		ID     int             `json:"id"`
		Error  json.RawMessage `json:"error"`
		Result struct {
			Bdevs []struct {
				Read  *uint64 `json:"bytes_read"`
				Write *uint64 `json:"bytes_written"`
			} `json:"bdevs"`
		} `json:"result"`
	}
	if err := json.NewDecoder(conn).Decode(&reply); err != nil {
		return perfBdevBytes{}, err
	}
	if reply.ID != 1 || len(reply.Error) != 0 || len(reply.Result.Bdevs) != 1 {
		return perfBdevBytes{}, fmt.Errorf("expected one bdev on an isolated OSD: id=%d bdevs=%d RPC error=%s", reply.ID, len(reply.Result.Bdevs), reply.Error)
	}
	stats := reply.Result.Bdevs[0]
	if stats.Read == nil || stats.Write == nil {
		return perfBdevBytes{}, fmt.Errorf("missing byte counters in SPDK result")
	}
	return perfBdevBytes{Read: *stats.Read, Write: *stats.Write}, nil
}

func TestImmutablePerformanceMatrix(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_PERF") != "1" {
		t.Skip("requires a dedicated immutable benchmark pool")
	}
	pool := uint64(perfInt(t, "POOL_ID", 2, 1, math.MaxInt32))
	hedgeBudget := perfInt(t, "HEDGE_INFLIGHT", 0, 0, 64)
	hedgeDelay := perfDuration(t, "HEDGE_DELAY")
	if hedgeDelay > 0 && hedgeBudget == 0 {
		t.Fatal("HEDGE_DELAY requires a positive HEDGE_INFLIGHT")
	}
	operations := perfInt(t, "OPS", 128, 1, 1000000)
	batchSize := perfInt(t, "BATCH_OPS", 128, 1, 1024)
	dataset := perfInt(t, "DATASET_MIB", 32, 4, 4096)
	if dataset%4 != 0 {
		t.Fatal("DATASET_MIB must be a multiple of 4")
	}
	pgCount := perfInt(t, "UNIFORM_PGS", 0, 2, 256)
	if pgCount != 0 && dataset/4%pgCount != 0 {
		t.Fatal("the number of dataset chunks must be divisible by UNIFORM_PGS")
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
		DialTimeout: 2 * time.Second, RequestTimeout: 5 * time.Second, MaxRetries: 20,
		NativePayloadSlots: perfInt(t, "NATIVE_PAYLOAD_SLOTS", 0, 2, 32),
		BackupRead:         omnistore.BackupReadConfig{Inflight: int32(hedgeBudget), Delay: hedgeDelay}}
	var registry *prometheus.Registry
	rdmaPortPath := os.Getenv("OMNISTORE_IMMUTABLE_PERF_RDMA_PORT")
	if rdmaPortPath != "" && cfg.DataTransport != "rdma" {
		t.Fatal("RDMA_PORT requires explicit RDMA transport")
	}
	rdmaPort := newPerfRDMAPort(t, rdmaPortPath)
	var bdevSockets []string
	if raw := os.Getenv("OMNISTORE_IMMUTABLE_PERF_SPDK_SOCKETS"); raw != "" {
		seen := make(map[string]bool)
		for _, socket := range strings.Split(raw, ",") {
			if socket == "" || seen[socket] {
				t.Fatalf("invalid or duplicate SPDK socket: %q", socket)
			}
			seen[socket] = true
			bdevSockets = append(bdevSockets, socket)
		}
	}
	measureTCPWire := os.Getenv("OMNISTORE_IMMUTABLE_PERF_TCP_WIRE") == "1"
	measureHedges := os.Getenv("OMNISTORE_IMMUTABLE_PERF_HEDGE_METRICS") == "1"
	if measureTCPWire && (cfg.DataTransport != "tcp" || hedgeBudget != 0) {
		t.Fatal("TCP_WIRE requires explicit TCP and disabled Backup Read (no outstanding speculative replies at measurement boundaries)")
	}
	if measureTCPWire || measureHedges {
		registry = prometheus.NewRegistry()
		cfg.MetricsRegisterer = registry
	}
	client, err := omnistore.NewNative(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var pageReader omnistore.NativePageLeaseClient
	if os.Getenv("OMNISTORE_IMMUTABLE_PERF_PAGE_LEASE") == "1" {
		var ok bool
		if pageReader, ok = client.(omnistore.NativePageLeaseClient); !ok {
			t.Fatal("SDK does not expose NativePageLeaseClient")
		}
		if cfg.DataTransport == "rdma" {
			for _, workers := range concurrency {
				if slots := pageReader.SharedReadLeaseSlots(); workers > slots {
					t.Fatalf("page-lease concurrency %d exceeds shared slot budget %d; set NATIVE_PAYLOAD_SLOTS identically in both comparison runs", workers, slots)
				}
			}
		}
	}
	measureMemory := os.Getenv("OMNISTORE_IMMUTABLE_PERF_MEMORY") == "1"
	random := rand.New(rand.NewSource(45852))
	payload := make([]byte, perfChunkSize)
	if _, err := random.Read(payload); err != nil {
		t.Fatal(err)
	}
	seed := make([]omnistore.NativeChunkRef, 0, dataset/4)
	defer func() {
		for _, ref := range seed {
			if err := client.DeleteChunk(ctx, ref); err != nil {
				t.Error(err)
			}
		}
	}()
	if pgCount != 0 {
		seedUniformPGs(t, ctx, client, pool, payload, &seed, pgCount)
	} else {
		for len(seed) < cap(seed) {
			ref, err := client.PutChunk(ctx, pool, payload)
			if err != nil {
				t.Fatal(err)
			}
			seed = append(seed, ref)
		}
	}
	t.Logf("pool=%d transport=%s hedge_inflight=%d hedge_delay=%s native_payload_slots=%d dataset=%d MiB batch=%d op_cap=%d warmup=%s duration=%s repeats=%d",
		pool, cfg.DataTransport, hedgeBudget, hedgeDelay, cfg.NativePayloadSlots, dataset, batchSize, operations, warmup, duration, repeats)
	for _, workload := range []perfWorkload{
		{"read-4KiB-random", 4 << 10, false, true},
		{"read-32KiB-random", 32 << 10, false, true},
		{"read-128KiB-random", 128 << 10, false, true},
		{"read-1MiB", 1 << 20, false, false},
		{"read-4MiB-sequential", perfChunkSize, false, false},
		{"read-4MiB-hot-chunk", perfChunkSize, false, false},
		{"write-4MiB-sequential-write-once", perfChunkSize, true, false},
		{"read-4MiB-random", perfChunkSize, false, true},
	} {
		targets := seed
		if workload.name == "read-4MiB-hot-chunk" {
			targets = seed[:1]
		}
		for _, workers := range concurrency {
			for repeat := 1; repeat <= repeats; repeat++ {
				name := fmt.Sprintf("%s/c%d/r%d", workload.name, workers, repeat)
				t.Run(name, func(t *testing.T) {
					run := func(limit time.Duration, report bool) {
						var samples []time.Duration
						var elapsed, cleanup, sdkCPU, osdCPU time.Duration
						var totals perfBatchCounters
						options := perfBatchOptions{pageReader: pageReader}
						if report {
							options.bdevSockets = bdevSockets
							options.rdmaPort = rdmaPort
							options.memory = measureMemory
						}
						for count := 0; count < operations && (count == 0 || limit == 0 || elapsed < limit); {
							size := batchSize
							if remaining := operations - count; remaining < size {
								size = remaining
							}
							batch, active, removed, sdkUsed, osdUsed := runPerfBatch(t, ctx, client, pool, payload, targets, workload,
								random, count, size, workers, options, &totals)
							if report {
								samples = append(samples, batch...)
							}
							elapsed, cleanup = elapsed+active, cleanup+removed
							sdkCPU, osdCPU = sdkCPU+sdkUsed, osdCPU+osdUsed
							count += len(batch)
						}
						if report {
							reportPerf(t, workload, samples, elapsed, cleanup, sdkCPU, osdCPU)
							if options.rdmaPort.unit != "" {
								t.Logf("rdma_port_unit=%s rdma_port_tx=%d rdma_port_rx=%d", options.rdmaPort.unit, totals.rdma.tx, totals.rdma.rx)
							}
							if len(options.bdevSockets) > 0 {
								logicalBytes := uint64(len(samples)) * uint64(workload.size)
								t.Logf("spdk_bdev_read_bytes=%d spdk_bdev_write_bytes=%d logical_bytes=%d spdk_read_amp=%.5f spdk_write_amp=%.5f",
									totals.bdev.Read, totals.bdev.Write, logicalBytes,
									float64(totals.bdev.Read)/float64(logicalBytes), float64(totals.bdev.Write)/float64(logicalBytes))
							}
							if options.memory {
								t.Logf("go_allocations_per_op=%.2f go_alloc_bytes_per_op=%.2f sdk_max_sampled_rss_KiB=%d",
									float64(totals.allocations)/float64(len(samples)), float64(totals.allocBytes)/float64(len(samples)), totals.sdkRSSHighKiB)
							}
							if options.pageReader != nil && !workload.write {
								t.Logf("native_page_leases=%d fallback_page_leases=%d native_slot_unavailable=%d",
									totals.nativeLeases, totals.fallbackLeases, totals.slotUnavailable)
							}
						}
					}
					if warmup > 0 {
						run(warmup, false)
					}
					wireOperation := "native_read"
					if workload.write {
						wireOperation = "native_put"
					}
					var beforeSent, beforeReceived, beforeLaunch, beforeWin float64
					if measureTCPWire {
						beforeSent, beforeReceived = perfTCPWire(t, registry, wireOperation)
					}
					if measureHedges && !workload.write {
						beforeLaunch, beforeWin = perfBackupReads(t, registry)
					}
					run(duration, true)
					if measureTCPWire {
						afterSent, afterReceived := perfTCPWire(t, registry, wireOperation)
						t.Logf("tcp_data_rpc_request_bytes=%.0f tcp_data_rpc_response_bytes=%.0f",
							afterSent-beforeSent, afterReceived-beforeReceived)
					}
					if measureHedges && !workload.write {
						afterLaunch, afterWin := perfBackupReads(t, registry)
						t.Logf("backup_reads_launched=%.0f backup_reads_won=%.0f", afterLaunch-beforeLaunch, afterWin-beforeWin)
					}
				})
			}
		}
	}
}

func seedUniformPGs(t *testing.T, ctx context.Context, client omnistore.NativeClient, pool uint64, payload []byte, seed *[]omnistore.NativeChunkRef, pgCount int) {
	t.Helper()
	intent, ok := client.(omnistore.NativeIntentClient)
	if !ok {
		t.Fatal("UNIFORM_PGS requires the native write intent API")
	}
	target := cap(*seed)
	perPG := target / pgCount
	buckets := make(map[uint64][]omnistore.NativeChunkRef, pgCount)
	for attempt := 0; len(*seed) < target && attempt < 8*target; attempt++ {
		var observed omnistore.NativeWriteAttempt
		ref, err := intent.PutChunkWithIntent(ctx, pool, payload, func(_ context.Context, next omnistore.NativeWriteAttempt) error {
			observed = next
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		pg := observed.PGID
		if ref != observed.Ref || len(buckets[pg]) == perPG || (buckets[pg] == nil && len(buckets) == pgCount) {
			if err := client.DeleteChunk(ctx, ref); err != nil {
				t.Fatal(err)
			}
			if ref != observed.Ref || buckets[pg] == nil {
				t.Fatalf("unexpected write intent for ref %+v: %+v", ref, observed)
			}
			continue
		}
		buckets[pg] = append(buckets[pg], ref)
		*seed = append(*seed, ref)
	}
	if len(*seed) != target {
		t.Fatalf("unable to seed %d PGs with %d chunks each: kept %d of %d", pgCount, perPG, len(*seed), target)
	}
	pgs := make([]uint64, 0, pgCount)
	for pg := range buckets {
		pgs = append(pgs, pg)
	}
	sort.Slice(pgs, func(first, second int) bool { return pgs[first] < pgs[second] })
	for index := range *seed {
		(*seed)[index] = buckets[pgs[index%pgCount]][index/pgCount]
	}
	t.Logf("uniform_read_seed pg_ids=%v chunks_per_pg=%d sequential_reads=round_robin random_reads=uniform_over_seed", pgs, perPG)
}

func perfTCPWire(t *testing.T, registry *prometheus.Registry, operation string) (sent, received float64) {
	t.Helper()
	if registry == nil {
		return 0, 0
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "omnistore_sdk_tcp_wire_bytes_total" {
			continue
		}
		for _, metric := range family.Metric {
			var matches bool
			var direction string
			for _, label := range metric.Label {
				switch label.GetName() {
				case "operation":
					matches = label.GetValue() == operation
				case "direction":
					direction = label.GetValue()
				}
			}
			if matches && direction == "request" {
				sent = metric.GetCounter().GetValue()
			} else if matches && direction == "response" {
				received = metric.GetCounter().GetValue()
			}
		}
	}
	return sent, received
}

func perfBackupReads(t *testing.T, registry *prometheus.Registry) (launched, won float64) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "omnistore_sdk_backup_reads_total" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "event" && label.GetValue() == "launched" {
					launched = metric.GetCounter().GetValue()
				}
				if label.GetName() == "event" && label.GetValue() == "won" {
					won = metric.GetCounter().GetValue()
				}
			}
		}
		return launched, won
	}
	t.Fatal("SDK backup-read metrics not registered")
	return 0, 0
}

func runPerfBatch(t *testing.T, ctx context.Context, client omnistore.NativeClient, pool uint64, payload []byte, seed []omnistore.NativeChunkRef, workload perfWorkload,
	random *rand.Rand, base, size, workers int, options perfBatchOptions, totals *perfBatchCounters) ([]time.Duration, time.Duration, time.Duration, time.Duration, time.Duration) {
	t.Helper()
	references := make([]omnistore.NativeChunkRef, size)
	offsets := make([]uint32, size)
	samples := make([]time.Duration, size)
	errs := make([]error, size)
	type leaseCounts struct{ native, fallback, unavailable int }
	var leases []leaseCounts
	if options.pageReader != nil && !workload.write {
		leases = make([]leaseCounts, workers)
	}
	if !workload.write {
		for index := range references {
			logical := base + index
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
			if !workload.write && options.pageReader == nil {
				buffer = make([]byte, workload.size)
			}
			ready.Done()
			<-start
			for index := worker; index < size; index += workers {
				started := time.Now()
				if workload.write {
					references[index], errs[index] = client.PutChunk(ctx, pool, payload)
				} else if options.pageReader != nil {
					lease, err := options.pageReader.ReadPageLease(ctx, references[index], offsets[index], uint32(workload.size))
					if lease != nil {
						if lease.NativeBacked() {
							leases[worker].native++
						} else {
							leases[worker].fallback++
						}
						if lease.NativeSlotUnavailable() {
							leases[worker].unavailable++
						}
						if err == nil {
							err = lease.WithBytes(func(data []byte) error {
								if len(data) != workload.size {
									return fmt.Errorf("short lease read: %d", len(data))
								}
								if index+workers >= size && !bytes.Equal(data, payload[int(offsets[index]):int(offsets[index])+len(data)]) {
									return fmt.Errorf("lease content mismatch at offset %d", offsets[index])
								}
								return nil
							})
						}
						lease.Close()
					} else if err == nil {
						err = fmt.Errorf("successful page read returned no lease")
					}
					errs[index] = err
				} else {
					count, err := client.ReadAt(ctx, references[index], offsets[index], buffer)
					errs[index] = err
					if err == nil && count != len(buffer) {
						errs[index] = fmt.Errorf("short read: %d", count)
					}
				}
				samples[index] = time.Since(started)
			}
			if buffer != nil && worker < size {
				last := worker + ((size-1-worker)/workers)*workers
				offset := int(offsets[last])
				if errs[last] == nil && !bytes.Equal(buffer, payload[offset:offset+len(buffer)]) {
					errs[last] = fmt.Errorf("read content mismatch at offset %d", offset)
				}
			}
		}(worker)
	}
	ready.Wait()
	bdevStart := perfBdevSnapshot(t, options.bdevSockets)
	rdmaStart := options.rdmaPort.snapshot(t)
	var memStart runtime.MemStats
	if options.memory {
		totals.sampleRSS(t)
		runtime.ReadMemStats(&memStart)
	}
	osdStart := perfOSDCPU(t)
	cpuStart := perfCPU(t)
	started := time.Now()
	close(start)
	complete.Wait()
	elapsed := time.Since(started)
	cpu := perfCPU(t) - cpuStart
	osdCPU := perfOSDCPU(t) - osdStart
	if options.memory {
		var memEnd runtime.MemStats
		runtime.ReadMemStats(&memEnd)
		totals.allocations += memEnd.Mallocs - memStart.Mallocs
		totals.allocBytes += memEnd.TotalAlloc - memStart.TotalAlloc
		totals.sampleRSS(t)
	}
	for _, counts := range leases {
		totals.nativeLeases += counts.native
		totals.fallbackLeases += counts.fallback
		totals.slotUnavailable += counts.unavailable
	}
	rdmaEnd := options.rdmaPort.snapshot(t)
	if rdmaEnd.tx < rdmaStart.tx || rdmaEnd.rx < rdmaStart.rx {
		t.Fatal("RDMA port counters reset during workload")
	}
	totals.rdma.tx += (rdmaEnd.tx - rdmaStart.tx) * options.rdmaPort.scale
	totals.rdma.rx += (rdmaEnd.rx - rdmaStart.rx) * options.rdmaPort.scale
	for index, after := range perfBdevSnapshot(t, options.bdevSockets) {
		before := bdevStart[index]
		if after.Read < before.Read || after.Write < before.Write {
			t.Fatalf("SPDK counters reset on %s: before=%+v after=%+v", options.bdevSockets[index], before, after)
		}
		totals.bdev.Read += after.Read - before.Read
		totals.bdev.Write += after.Write - before.Write
	}
	var cleanup time.Duration
	if workload.write {
		started := time.Now()
		for index, ref := range references {
			if errs[index] == nil {
				errs[index] = client.DeleteChunk(ctx, ref)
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
