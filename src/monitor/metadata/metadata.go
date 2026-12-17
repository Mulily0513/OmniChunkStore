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
	"monitor/observability"
	"net/url"
	"time"

	"github.com/coreos/etcd/clientv3"
	"github.com/coreos/etcd/embed"
)

type EtcdClient struct {
	client   *clientv3.Client
	fence    *clientv3.Cmp
	revision int64
	term     context.Context
	stopTerm context.CancelFunc
}

// ErrFenceLost means etcd rejected a mutation by a previous leader.
var ErrFenceLost = errors.New("monitor leadership fence lost")

// WithFence returns a view of the same connection scoped to one leadership term.
// Only the owner of the original connection closes it.
func (c *EtcdClient) WithFence(key string, creationRevision int64) *EtcdClient {
	fence := clientv3.Compare(clientv3.CreateRevision(key), "=", creationRevision)
	return &EtcdClient{client: c.client, fence: &fence, revision: creationRevision}
}

// ActiveRevision verifies the current election term before dispatching a control RPC.
func (c *EtcdClient) ActiveRevision(ctx context.Context) (int64, error) {
	if c.fence == nil {
		return 0, ErrFenceLost
	}
	result, err := c.client.Txn(ctx).If(*c.fence).Commit()
	if err != nil {
		return 0, err
	}
	if !result.Succeeded {
		return 0, ErrFenceLost
	}
	return c.revision, nil
}

// BindTerm stops leadership when a fenced write has an uncertain outcome.
func (c *EtcdClient) BindTerm(term context.Context, cancel context.CancelFunc) {
	c.term, c.stopTerm = term, cancel
}

// HasCreationRevision checks the election key with a linearizable read.
func (c *EtcdClient) HasCreationRevision(ctx context.Context, key string, revision int64) (bool, error) {
	result, err := c.client.Get(ctx, key)
	if err != nil {
		return false, err
	}
	return len(result.Kvs) == 1 && result.Kvs[0].CreateRevision == revision, nil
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

// Close releases the etcd client's connections.
func (c *EtcdClient) Close() error {
	return c.client.Close()
}

// Put writes a key-value pair to the Etcd database.
//
// ctx is the context for the operation.
// key is the key to be written.
// value is the value to be written.
// Returns an error if the key-value pair could not be written.
func (c *EtcdClient) Put(ctx context.Context, key string, value string) error {
	if c.fence != nil {
		return c.NewTxn().Put(key, value).Commit(ctx)
	}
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
	if c.fence != nil {
		return c.NewTxn().Delete(key).Commit(ctx)
	}
	finish := observability.TrackContextStage(ctx, "etcd_delete")
	_, err := c.client.Delete(ctx, key)
	finish(err)
	if err != nil {
		return fmt.Errorf("failed to delete key-value pair: %v", err)
	}
	return nil
}

// AcquireLeaseKey creates a lease-backed key only if it is absent. A successful
// result is the key's creation revision, which uniquely identifies the term.
func (c *EtcdClient) AcquireLeaseKey(ctx context.Context, key, value string, lid LeaseID) (int64, error) {
	finish := observability.TrackContextStage(ctx, "etcd_txn")
	resp, err := c.client.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, value, clientv3.WithLease(clientv3.LeaseID(lid)))).
		Commit()
	finish(err)
	if err != nil {
		return 0, fmt.Errorf("acquire lease key: %w", err)
	}
	if !resp.Succeeded {
		return 0, nil
	}
	return resp.Header.Revision, nil
}

func (c *EtcdClient) Revoke(ctx context.Context, id LeaseID) error {
	_, err := c.client.Revoke(ctx, clientv3.LeaseID(id))
	return err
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
	Key         string
	Value       string
	ModRevision int64
}

// GetWithPrefix retrieves all key-value pairs with the given prefix from etcd.
func (c *EtcdClient) GetWithPrefix(ctx context.Context, prefix string) ([]KeyValue, error) {
	kvs, _, err := c.GetPrefixSnapshot(ctx, prefix)
	return kvs, err
}

// GetPrefixSnapshot returns the values and revision from the same linearizable read.
func (c *EtcdClient) GetPrefixSnapshot(ctx context.Context, prefix string) ([]KeyValue, int64, error) {
	finish := observability.TrackContextStage(ctx, "etcd_get_prefix")
	resp, err := c.client.Get(ctx, prefix, clientv3.WithPrefix())
	finish(err)
	if err != nil {
		return nil, 0, err
	}

	kvs := make([]KeyValue, len(resp.Kvs))
	for i, kv := range resp.Kvs {
		kvs[i] = KeyValue{
			Key:         string(kv.Key),
			Value:       string(kv.Value),
			ModRevision: kv.ModRevision,
		}
	}

	return kvs, resp.Header.Revision, nil
}

func (c *EtcdClient) NewTxn() *TxnBuilder {
	return &TxnBuilder{
		client:   c.client,
		fence:    c.fence,
		term:     c.term,
		stopTerm: c.stopTerm,
		ops:      make([]clientv3.Op, 0),
	}
}

type TxnBuilder struct {
	client   *clientv3.Client
	fence    *clientv3.Cmp
	term     context.Context
	stopTerm context.CancelFunc
	ops      []clientv3.Op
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
	_, err := t.CommitRevision(ctx)
	return err
}

// CommitRevision atomically applies the operations and returns the commit revision.
func (t *TxnBuilder) CommitRevision(ctx context.Context) (int64, error) {
	if t.term != nil {
		if err := t.term.Err(); err != nil {
			return 0, err
		}
		deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		ctx = deadline
	}
	finish := observability.TrackContextStage(ctx, "etcd_txn")
	txn := t.client.Txn(ctx)
	if t.fence != nil {
		txn = txn.If(*t.fence)
	}
	resp, err := txn.Then(t.ops...).Commit()
	if err == nil && !resp.Succeeded {
		err = ErrFenceLost
	}
	finish(err)
	if err != nil {
		if t.stopTerm != nil {
			t.stopTerm()
		}
		return 0, fmt.Errorf("failed to execute transaction: %w", err)
	}
	return resp.Header.Revision, nil
}

type ServerConfig struct {
	DataDir, Name, InitialCluster                            string
	AdvertiseClient, AdvertisePeer, ListenClient, ListenPeer []string
}

// NewServer starts an embedded etcd instance with the supplied deployment options.
func NewServer(appCfg ServerConfig) (e *embed.Etcd, err error) {
	cfg := embed.NewConfig()
	cfg.Debug = false

	if appCfg.DataDir == "" {
		cfg.Dir = "/var/lib/omnistore/monitor"
	} else {
		cfg.Dir = appCfg.DataDir
	}

	if appCfg.Name == "" {
		cfg.Name = "monitor"
	} else {
		cfg.Name = appCfg.Name
	}

	if appCfg.InitialCluster == "" {
		cfg.InitialCluster = "monitor=http://localhost:2380"
	} else {
		cfg.InitialCluster = appCfg.InitialCluster
	}

	if len(appCfg.AdvertiseClient) > 0 {
		cfg.ACUrls = []url.URL{}
		for _, item := range appCfg.AdvertiseClient {
			parsed, _ := url.Parse(item)
			cfg.ACUrls = append(cfg.ACUrls, *parsed)
		}
	}

	if len(appCfg.AdvertisePeer) > 0 {
		cfg.APUrls = []url.URL{}
		for _, item := range appCfg.AdvertisePeer {
			parsed, _ := url.Parse(item)
			cfg.APUrls = append(cfg.APUrls, *parsed)
		}
	}

	if len(appCfg.ListenPeer) > 0 {
		cfg.LPUrls = []url.URL{}
		for _, item := range appCfg.ListenPeer {
			parsed, _ := url.Parse(item)
			cfg.LPUrls = append(cfg.LPUrls, *parsed)
		}
	}

	if len(cfg.LCUrls) > 0 {
		cfg.LCUrls = []url.URL{}
		for _, item := range appCfg.ListenClient {
			parsed, _ := url.Parse(item)
			cfg.LCUrls = append(cfg.LCUrls, *parsed)
		}
	}

	return embed.StartEtcd(cfg)
}
