/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package metadata

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/coreos/etcd/embed"
	pb "github.com/coreos/etcd/etcdserver/etcdserverpb"
	"google.golang.org/grpc"
)

func TestEtcdAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LCUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.LPUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	server, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	select {
	case <-server.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal("embedded etcd did not start")
	}
	client, err := NewEtcdClient([]string{server.Clients[0].Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.client.Close()

	// Put example
	err = client.Put(ctx, "key1", "value1")
	if err != nil {
		t.Fatalf("Failed to put key-value pair: %v", err)
	}
	fmt.Println("Key-value pair stored successfully.")

	// Get example
	value, err := client.Get(ctx, "key1")
	if err != nil {
		t.Fatalf("Failed to get value for key: %v", err)
	}
	expectedValue := "value1"
	if value != expectedValue {
		t.Errorf("Expected value: %s, got: %s", expectedValue, value)
	}

	// Transaction example
	txn := client.NewTxn()
	err = txn.Put("key2", "value2").
		Delete("key1").
		Put("key3", "value3").
		Commit(ctx)
	if err != nil {
		t.Fatalf("Failed to execute transaction: %v", err)
	}
	fmt.Println("Transaction executed successfully.")

	// Verify transaction effects
	value, err = client.Get(ctx, "key1")
	if err == nil {
		t.Errorf("Expected error for deleted key 'key1', got value: %s", value)
	}

	value, err = client.Get(ctx, "key2")
	if err != nil {
		t.Fatalf("Failed to get value for key 'key2': %v", err)
	}
	expectedValue = "value2"
	if value != expectedValue {
		t.Errorf("Expected value: %s, got: %s", expectedValue, value)
	}

	value, err = client.Get(ctx, "key3")
	if err != nil {
		t.Fatalf("Failed to get value for key 'key3': %v", err)
	}
	expectedValue = "value3"
	if value != expectedValue {
		t.Errorf("Expected value: %s, got: %s", expectedValue, value)
	}
	prefix := fmt.Sprintf("/test/config/%d/", time.Now().UnixNano())
	defer client.NewTxn().Delete(prefix + "a").Delete(prefix + "b").Commit(ctx)
	rev, err := client.NewTxn().Put(prefix+"a", "one").Put(prefix+"b", "two").CommitRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	kvs, snapshotRev, err := client.GetPrefixSnapshot(ctx, prefix)
	if err != nil || snapshotRev < rev || rev == 0 || len(kvs) != 2 {
		t.Fatalf("snapshot at %d after commit %d: %v, %v", snapshotRev, rev, kvs, err)
	}
	want := map[string]string{prefix + "a": "one", prefix + "b": "two"}
	for _, kv := range kvs {
		if want[kv.Key] != kv.Value {
			t.Fatalf("unexpected snapshot entry: %+v", kv)
		}
	}

	fenceKey := prefix + "leader"
	firstLease, err := client.Grant(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	firstRevision, err := client.AcquireLeaseKey(ctx, fenceKey, "same-monitor", firstLease)
	if err != nil || firstRevision == 0 {
		t.Fatalf("first leadership: revision=%d, err=%v", firstRevision, err)
	}
	oldLeader := client.WithFence(fenceKey, firstRevision)
	if err := oldLeader.Put(ctx, prefix+"fenced", "first"); err != nil {
		t.Fatal(err)
	}
	if err := client.Revoke(ctx, firstLease); err != nil {
		t.Fatal(err)
	}
	secondLease, err := client.Grant(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Revoke(ctx, secondLease)
	secondRevision, err := client.AcquireLeaseKey(ctx, fenceKey, "same-monitor", secondLease)
	if err != nil || secondRevision <= firstRevision {
		t.Fatalf("second leadership: revision=%d, err=%v", secondRevision, err)
	}
	newLeader := client.WithFence(fenceKey, secondRevision)
	if err := newLeader.Put(ctx, prefix+"fenced", "second"); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		oldLeader.Put(ctx, prefix+"fenced", "stale"),
		oldLeader.Delete(ctx, prefix+"fenced"),
		oldLeader.NewTxn().Put(prefix+"fenced", "stale batch").Commit(ctx),
	} {
		if !errors.Is(err, ErrFenceLost) {
			t.Fatalf("stale mutation returned %v", err)
		}
	}
	if value, err := client.Get(ctx, prefix+"fenced"); err != nil || value != "second" {
		t.Fatalf("stale term changed the value: %q, %v", value, err)
	}

	t.Run("chunk ID allocator", func(t *testing.T) {
		if _, _, err := newLeader.AllocateChunkIDRange(ctx); !errors.Is(err, ErrChunkIDWatermark) {
			t.Fatalf("missing watermark: %v", err)
		}
		if err := client.Put(ctx, ChunkIDHighWatermarkKey, "0"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := oldLeader.AllocateChunkIDRange(ctx); !errors.Is(err, ErrFenceLost) {
			t.Fatalf("stale leader: %v", err)
		}
		const workers = 16
		var pending sync.WaitGroup
		starts := make(chan uint64, workers)
		for worker := 0; worker < workers; worker++ {
			pending.Add(1)
			go func() {
				defer pending.Done()
				start, end, err := newLeader.AllocateChunkIDRange(ctx)
				if err != nil || start == 0 || end-start+1 != ChunkIDRangeSize {
					t.Errorf("range [%d,%d]: %v", start, end, err)
					return
				}
				starts <- start
			}()
		}
		pending.Wait()
		close(starts)
		seen := make(map[uint64]bool, workers)
		for start := range starts {
			if (start-1)%ChunkIDRangeSize != 0 || seen[start] {
				t.Fatalf("invalid or overlapping range starting at %d", start)
			}
			seen[start] = true
		}
		if len(seen) != workers {
			t.Fatalf("got %d ranges, want %d", len(seen), workers)
		}
		if err := client.Put(ctx, ChunkIDHighWatermarkKey, strconv.FormatUint(math.MaxUint64-ChunkIDRangeSize, 10)); err != nil {
			t.Fatal(err)
		}
		if start, end, err := newLeader.AllocateChunkIDRange(ctx); err != nil || start != math.MaxUint64-ChunkIDRangeSize+1 || end != math.MaxUint64 {
			t.Fatalf("last range [%d,%d]: %v", start, end, err)
		}
		if _, _, err := newLeader.AllocateChunkIDRange(ctx); !errors.Is(err, ErrChunkIDExhausted) {
			t.Fatalf("overflow: %v", err)
		}
		if err := client.Delete(ctx, ChunkIDHighWatermarkKey); err != nil {
			t.Fatal(err)
		}
		if _, _, err := newLeader.AllocateChunkIDRange(ctx); !errors.Is(err, ErrChunkIDWatermark) {
			t.Fatalf("deleted watermark: %v", err)
		}
	})

	t.Run("committed transaction with lost response", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		proxy := grpc.NewServer()
		pb.RegisterKVServer(proxy, &lostTxnResponse{target: pb.NewKVClient(client.client.ActiveConnection())})
		go proxy.Serve(listener)
		defer proxy.Stop()
		proxyClient, err := NewEtcdClient([]string{listener.Addr().String()})
		if err != nil {
			t.Fatal(err)
		}
		defer proxyClient.Close()
		term, stopTerm := context.WithCancel(ctx)
		defer stopTerm()
		view := proxyClient.WithFence(fenceKey, secondRevision)
		view.BindTerm(term, stopTerm)

		request, cancelRequest := context.WithTimeout(ctx, time.Second)
		defer cancelRequest()
		key := prefix + "committed-without-response"
		if err := view.Put(request, key, "durable"); err == nil || term.Err() == nil {
			t.Fatalf("ambiguous transaction did not terminate leadership: %v", err)
		}
		if err := view.Put(ctx, key, "stale"); !errors.Is(err, context.Canceled) {
			t.Fatalf("terminated leadership accepted another write: %v", err)
		}
		if err := client.Put(ctx, ChunkIDHighWatermarkKey, "0"); err != nil {
			t.Fatal(err)
		}
		allocation, cancelAllocation := context.WithTimeout(ctx, time.Second)
		defer cancelAllocation()
		start, end, err := proxyClient.WithFence(fenceKey, secondRevision).AllocateChunkIDRange(allocation)
		if err == nil || start != 0 || end != 0 {
			t.Fatalf("unacknowledged allocation returned [%d,%d]: %v", start, end, err)
		}
		if high, err := client.Get(ctx, ChunkIDHighWatermarkKey); err != nil || high != strconv.FormatUint(ChunkIDRangeSize, 10) {
			t.Fatalf("unacknowledged watermark: %q, %v", high, err)
		}
		if err := client.Revoke(ctx, secondLease); err != nil {
			t.Fatal(err)
		}
		lease, err := client.Grant(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Revoke(ctx, lease)
		revision, err := client.AcquireLeaseKey(ctx, fenceKey, "successor", lease)
		if err != nil || revision <= secondRevision {
			t.Fatalf("takeover after ambiguous transaction: %d, %v", revision, err)
		}
		if got, err := client.WithFence(fenceKey, revision).Get(ctx, key); err != nil || got != "durable" {
			t.Fatalf("successor did not recover the committed value: %q, %v", got, err)
		}
		if start, end, err := client.WithFence(fenceKey, revision).AllocateChunkIDRange(ctx); err != nil || start != ChunkIDRangeSize+1 || end != 2*ChunkIDRangeSize {
			t.Fatalf("successor reused or skipped the committed range: [%d,%d], %v", start, end, err)
		}
	})
}

func TestChunkIDWatermarkSurvivesEtcdRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	directory := t.TempDir()
	open := func() (*EtcdClient, func()) {
		cfg := embed.NewConfig()
		cfg.Dir = directory
		cfg.LCUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
		cfg.LPUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
		server, err := embed.StartEtcd(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var closed sync.Once
		stop := func() { closed.Do(server.Close) }
		t.Cleanup(stop)
		select {
		case <-server.Server.ReadyNotify():
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		client, err := NewEtcdClient([]string{server.Clients[0].Addr().String()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client, stop
	}
	const fence = "/allocator-restart-election"
	first, stop := open()
	results := make(chan error, 6)
	for count := 0; count < cap(results); count++ {
		go func() { results <- first.BootstrapChunkIDs(ctx) }()
	}
	for count := 0; count < cap(results); count++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	cluster, err := first.client.Get(ctx, chunkIDClusterKey)
	if err != nil || len(cluster.Kvs) != 1 {
		t.Fatalf("bootstrap identity: %v, %v", cluster, err)
	}
	watermark, err := first.client.Get(ctx, ChunkIDHighWatermarkKey)
	if err != nil || len(watermark.Kvs) != 1 || watermark.Kvs[0].CreateRevision != cluster.Kvs[0].CreateRevision {
		t.Fatalf("watermark and identity must be created atomically: %v, %v", watermark, err)
	}
	lease, err := first.Grant(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := first.AcquireLeaseKey(ctx, fence, "first", lease)
	if err != nil {
		t.Fatal(err)
	}
	leader := first.WithFence(fence, revision)
	if start, end, err := leader.AllocateChunkIDRange(ctx); err != nil || start != 1 || end != ChunkIDRangeSize {
		t.Fatalf("initial range [%d,%d]: %v", start, end, err)
	}
	stop()
	offline, done := context.WithTimeout(ctx, 200*time.Millisecond)
	defer done()
	if start, end, err := leader.AllocateChunkIDRange(offline); err == nil || start != 0 || end != 0 {
		t.Fatalf("offline allocation returned [%d,%d]: %v", start, end, err)
	}
	second, _ := open()
	if err := second.BootstrapChunkIDs(ctx); err != nil {
		t.Fatal(err)
	}
	if err := second.Revoke(ctx, lease); err != nil {
		t.Fatal(err)
	}
	lease, err = second.Grant(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	nextRevision, err := second.AcquireLeaseKey(ctx, fence, "second", lease)
	if err != nil || nextRevision <= revision {
		t.Fatalf("restart election: revision=%d err=%v", nextRevision, err)
	}
	if start, end, err := second.WithFence(fence, nextRevision).AllocateChunkIDRange(ctx); err != nil ||
		start != ChunkIDRangeSize+1 || end != 2*ChunkIDRangeSize {
		t.Fatalf("range after restart [%d,%d]: %v", start, end, err)
	}
	if err := second.Delete(ctx, ChunkIDHighWatermarkKey); err != nil {
		t.Fatal(err)
	}
	if err := second.BootstrapChunkIDs(ctx); !errors.Is(err, ErrChunkIDWatermark) {
		t.Fatalf("missing watermark: %v", err)
	}
	if err := second.Put(ctx, ChunkIDHighWatermarkKey, "invalid"); err != nil {
		t.Fatal(err)
	}
	if err := second.BootstrapChunkIDs(ctx); !errors.Is(err, ErrChunkIDWatermark) {
		t.Fatalf("invalid watermark: %v", err)
	}
	if err := second.Put(ctx, ChunkIDHighWatermarkKey, strconv.FormatUint(2*ChunkIDRangeSize, 10)); err != nil {
		t.Fatal(err)
	}
	if err := second.Put(ctx, chunkIDClusterKey, "not-this-cluster"); err != nil {
		t.Fatal(err)
	}
	if err := second.BootstrapChunkIDs(ctx); !errors.Is(err, ErrChunkIDCluster) {
		t.Fatalf("foreign identity: %v", err)
	}
	if err := second.Delete(ctx, chunkIDClusterKey); err != nil {
		t.Fatal(err)
	}
	if err := second.Delete(ctx, ChunkIDHighWatermarkKey); err != nil {
		t.Fatal(err)
	}
	if err := second.Delete(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if err := second.BootstrapChunkIDs(ctx); !errors.Is(err, ErrChunkIDCluster) {
		t.Fatalf("used etcd with deleted keys: %v", err)
	}
	if _, err := second.Get(ctx, ChunkIDHighWatermarkKey); !errors.Is(err, ErrorKeyNotFound) {
		t.Fatalf("failed bootstrap must not recreate watermark: %v", err)
	}
}

type lostTxnResponse struct {
	pb.KVServer
	target pb.KVClient
}

func (p *lostTxnResponse) Range(ctx context.Context, request *pb.RangeRequest) (*pb.RangeResponse, error) {
	return p.target.Range(ctx, request)
}

func (p *lostTxnResponse) Txn(ctx context.Context, request *pb.TxnRequest) (*pb.TxnResponse, error) {
	if _, err := p.target.Txn(ctx, request); err != nil {
		return nil, err
	}
	// The write committed. Hold the response until the original caller times out.
	<-ctx.Done()
	return nil, ctx.Err()
}
