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
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/coreos/etcd/embed"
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

}
