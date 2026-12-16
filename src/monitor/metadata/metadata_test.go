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
	"net"
	"net/url"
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
	})
}

type lostTxnResponse struct {
	pb.KVServer
	target pb.KVClient
}

func (p *lostTxnResponse) Txn(ctx context.Context, request *pb.TxnRequest) (*pb.TxnResponse, error) {
	if _, err := p.target.Txn(ctx, request); err != nil {
		return nil, err
	}
	// The write committed. Hold the response until the original caller times out.
	<-ctx.Done()
	return nil, ctx.Err()
}
