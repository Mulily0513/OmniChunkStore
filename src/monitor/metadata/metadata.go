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
	"monitor/config"
	"monitor/observability"
	"net/url"

	"github.com/coreos/etcd/clientv3"
	"github.com/coreos/etcd/embed"
)

type EtcdClient struct {
	client *clientv3.Client
}

type LeaseID clientv3.LeaseID

type ErrorCode int

const ErrorKeyNotFound ErrorCode = 404

func (e ErrorCode) Error() string {
	switch e {
	case ErrorKeyNotFound:
		return "Not found"
	default:
		return "Unknown error"
	}
}

func NewEtcdClient(endpoints []string) (*EtcdClient, error) {
	clientConfig := clientv3.Config{
		Endpoints: endpoints,
	}
	client, err := clientv3.New(clientConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create etcd client: %v", err)
	}

	return &EtcdClient{
		client: client,
	}, nil
}

// Put writes a key-value pair to the Etcd database.
//
// ctx is the context for the operation.
// key is the key to be written.
// value is the value to be written.
// Returns an error if the key-value pair could not be written.
func (c *EtcdClient) Put(ctx context.Context, key string, value string) error {
	finish := observability.TrackContextStage(ctx, "etcd_put")
	_, err := c.client.Put(ctx, key, value)
	finish(err)
	if err != nil {
		return fmt.Errorf("failed to put key-value pair: %v", err)
	}
	return nil
}

// Delete removes a key-value pair from the Etcd database.
//
// ctx is the context for the operation.
// key is the key to be written.
// Returns an error if the key-value pair could not be written.
func (c *EtcdClient) Delete(ctx context.Context, key string) error {
	finish := observability.TrackContextStage(ctx, "etcd_delete")
	_, err := c.client.Delete(ctx, key)
	finish(err)
	if err != nil {
		return fmt.Errorf("failed to delete key-value pair: %v", err)
	}
	return nil
}

// PutAndLease puts a value in the etcd key-value store and associates it with a lease.
//
// ctx - The context.Context object for the request.
// key - The key to store the value.
// value - The value to store.
// lid - The LeaseID to associate with the value.
// Returns true if the value was successfully stored, false otherwise.
// Returns an error if there was a problem putting and leasing the value.
func (c *EtcdClient) PutAndLease(ctx context.Context, key, value string, lid LeaseID) (bool, error) {
	finish := observability.TrackContextStage(ctx, "etcd_txn")
	resp, err := c.client.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, value, clientv3.WithLease(clientv3.LeaseID(lid)))).
		Commit()
	finish(err)

	if err != nil {
		return false, fmt.Errorf("failed to put and lease: %v", err)
	}
	return resp.Succeeded, nil
}

// Grant grants a lease with the given time-to-live (TTL).
//
// ctx: The context.Context object for cancellation and timeouts.
// ttl: The time-to-live (TTL) for the lease in seconds.
// Returns the granted LeaseID and any error encountered.
func (c *EtcdClient) Grant(ctx context.Context, ttl int64) (LeaseID, error) {
	finish := observability.TrackContextStage(ctx, "etcd_lease_grant")
	resp, err := c.client.Grant(ctx, ttl)
	finish(err)
	if err != nil {
		return -1, fmt.Errorf("failed to grant lease: %v", err)
	}
	return LeaseID(resp.ID), nil
}

// KeepAliveOnce keeps a lease alive once and returns any error encountered.
//
// ctx: The context for the request.
// id: The ID of the lease to keep alive.
// error: Any error encountered.
func (c *EtcdClient) KeepAliveOnce(ctx context.Context, id LeaseID) error {
	finish := observability.TrackContextStage(ctx, "etcd_lease_keepalive")
	_, err := c.client.KeepAliveOnce(ctx, clientv3.LeaseID(id))
	finish(err)
	if err != nil {
		return fmt.Errorf("failed to grant lease: %v", err)
	}
	return nil
}

// Get retrieves the value associated with the given key from the EtcdClient.
//
// It takes a context.Context and a string key as parameters.
// It returns a string value and an error.
func (c *EtcdClient) Get(ctx context.Context, key string) (string, error) {
	finish := observability.TrackContextStage(ctx, "etcd_get")
	resp, err := c.client.Get(ctx, key)
	finish(err)
	if err != nil {
		return "", fmt.Errorf("failed to get value for key: %v", err)
	}

	if len(resp.Kvs) == 0 {
		return "", ErrorKeyNotFound
	}

	return string(resp.Kvs[0].Value), nil
}

// KeyValue represents a key-value pair.
type KeyValue struct {
	Key   string
	Value string
}

// GetWithPrefix retrieves all key-value pairs with the given prefix from etcd.
func (c *EtcdClient) GetWithPrefix(ctx context.Context, prefix string) ([]KeyValue, error) {
	finish := observability.TrackContextStage(ctx, "etcd_get_prefix")
	resp, err := c.client.Get(ctx, prefix, clientv3.WithPrefix())
	finish(err)
	if err != nil {
		return nil, err
	}

	kvs := make([]KeyValue, len(resp.Kvs))
	for i, kv := range resp.Kvs {
		kvs[i] = KeyValue{
			Key:   string(kv.Key),
			Value: string(kv.Value),
		}
	}

	return kvs, nil
}

func (c *EtcdClient) GetPrefixPage(ctx context.Context, prefix, after string, limit int64) ([]KeyValue, error) {
	start := prefix
	if after != "" {
		start = after + "\x00"
	}
	response, err := c.client.Get(ctx, start, clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend), clientv3.WithLimit(limit))
	if err != nil {
		return nil, err
	}
	entries := make([]KeyValue, 0, len(response.Kvs))
	for _, entry := range response.Kvs {
		entries = append(entries, KeyValue{Key: string(entry.Key), Value: string(entry.Value)})
	}
	return entries, nil
}

func (c *EtcdClient) CompareAndPut(ctx context.Context, key string, expectedRevision int64, value string, fences ...string) (bool, error) {
	return c.compareAndMutate(ctx, key, expectedRevision, fences, clientv3.OpPut(key, value))
}

func (c *EtcdClient) CompareAndPutDerived(ctx context.Context, sourceKey string, sourceRevision int64, key, value string, fences ...string) (bool, error) {
	return c.compareAndMutate(ctx, sourceKey, sourceRevision, fences, clientv3.OpPut(key, value))
}

func (c *EtcdClient) PutOnceAtRevision(ctx context.Context, sourceKey string, sourceRevision int64, key, value string) (bool, error) {
	if sourceRevision <= 0 || sourceKey == key {
		return false, fmt.Errorf("invalid source revision for conditional metadata write")
	}
	source := clientv3.Compare(clientv3.ModRevision(sourceKey), "=", sourceRevision)
	result, err := c.client.Txn(ctx).If(source, clientv3.Compare(clientv3.Version(key), "=", 0)).
		Then(clientv3.OpPut(key, value)).Commit()
	if err != nil || result.Succeeded {
		return err == nil && result.Succeeded, err
	}
	return c.MatchesAtRevision(ctx, sourceKey, sourceRevision, key, value)
}

func (c *EtcdClient) MatchesAtRevision(ctx context.Context, sourceKey string, sourceRevision int64, key, value string) (bool, error) {
	result, err := c.client.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(sourceKey), "=", sourceRevision), clientv3.Compare(clientv3.Version(key), ">", 0), clientv3.Compare(clientv3.Value(key), "=", value)).
		Then(clientv3.OpGet(key)).Commit()
	return err == nil && result.Succeeded, err
}

func (c *EtcdClient) CompareAndPutIndexed(ctx context.Context, key string, expectedRevision int64, value, indexKey string, indexValue *string, fences ...string) (bool, error) {
	index := clientv3.OpDelete(indexKey)
	if indexValue != nil {
		index = clientv3.OpPut(indexKey, *indexValue)
	}
	return c.compareAndMutate(ctx, key, expectedRevision, fences, clientv3.OpPut(key, value), index)
}

func (c *EtcdClient) compareAndMutate(ctx context.Context, key string, expectedRevision int64, fences []string, ops ...clientv3.Op) (bool, error) {
	conditions := []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(key), "=", expectedRevision)}
	var inspect []clientv3.Op
	for _, fence := range fences {
		conditions = append(conditions, clientv3.Compare(clientv3.Version(fence), "=", 0))
		inspect = append(inspect, clientv3.OpGet(fence))
	}
	txn := c.client.Txn(ctx).If(conditions...).Then(ops...)
	if len(inspect) != 0 {
		txn = txn.Else(inspect...)
	}
	result, err := txn.Commit()
	if err != nil {
		return false, err
	}
	if !result.Succeeded {
		for _, response := range result.Responses {
			if len(response.GetResponseRange().Kvs) != 0 {
				return false, fmt.Errorf("metadata mutation fenced")
			}
		}
	}
	return result.Succeeded, nil
}

func (c *EtcdClient) GetVersioned(ctx context.Context, key string) (string, int64, error) {
	result, err := c.client.Get(ctx, key)
	if err != nil || len(result.Kvs) == 0 {
		return "", 0, err
	}
	return string(result.Kvs[0].Value), result.Kvs[0].ModRevision, nil
}

func (c *EtcdClient) NewTxn() *TxnBuilder {
	return &TxnBuilder{
		client: c.client,
		ops:    make([]clientv3.Op, 0),
	}
}

type TxnBuilder struct {
	client *clientv3.Client
	ops    []clientv3.Op
}

func (t *TxnBuilder) Put(key, value string) *TxnBuilder {
	t.ops = append(t.ops, clientv3.OpPut(key, value))
	return t
}

func (t *TxnBuilder) Delete(key string) *TxnBuilder {
	t.ops = append(t.ops, clientv3.OpDelete(key))
	return t
}

func (t *TxnBuilder) Commit(ctx context.Context) error {
	finish := observability.TrackContextStage(ctx, "etcd_txn")
	_, err := t.client.Txn(ctx).Then(t.ops...).Commit()
	finish(err)
	if err != nil {
		return fmt.Errorf("failed to execute transaction: %v", err)
	}
	return nil
}

// NewServer initializes and starts a new Etcd server.
//
// It takes no parameters and returns an embed.Etcd instance and an error.
func NewServer(appCfg *config.Config) (e *embed.Etcd, err error) {
	cfg := embed.NewConfig()
	cfg.Debug = false

	if appCfg.DataDir == "" {
		cfg.Dir = "/var/lib/omnistore/monitor"
	} else {
		cfg.Dir = appCfg.DataDir
	}

	if appCfg.EtcdName == "" {
		cfg.Name = "monitor"
	} else {
		cfg.Name = appCfg.EtcdName
	}

	if appCfg.EtcdInitialCluster == "" {
		cfg.InitialCluster = "monitor=http://localhost:2380"
	} else {
		cfg.InitialCluster = appCfg.EtcdInitialCluster
	}

	if len(appCfg.EtcdACUrls) > 0 {
		cfg.ACUrls = []url.URL{}
		for _, item := range appCfg.EtcdACUrls {
			parsed, _ := url.Parse(item)
			cfg.ACUrls = append(cfg.ACUrls, *parsed)
		}
	}

	if len(appCfg.EtcdAPUrls) > 0 {
		cfg.APUrls = []url.URL{}
		for _, item := range appCfg.EtcdAPUrls {
			parsed, _ := url.Parse(item)
			cfg.APUrls = append(cfg.APUrls, *parsed)
		}
	}

	if len(appCfg.EtcdLPUrls) > 0 {
		cfg.LPUrls = []url.URL{}
		for _, item := range appCfg.EtcdLPUrls {
			parsed, _ := url.Parse(item)
			cfg.LPUrls = append(cfg.LPUrls, *parsed)
		}
	}

	if len(cfg.LCUrls) > 0 {
		cfg.LCUrls = []url.URL{}
		for _, item := range appCfg.EtcdLCUrls {
			parsed, _ := url.Parse(item)
			cfg.LCUrls = append(cfg.LCUrls, *parsed)
		}
	}

	return embed.StartEtcd(cfg)
}
