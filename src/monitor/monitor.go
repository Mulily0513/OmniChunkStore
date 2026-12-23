// SPDX-License-Identifier: MulanPSL-2.0
package monitor

import (
	"context"
	"fmt"
	"monitor/cluster"
	"monitor/config"
	"monitor/coordination"
	"monitor/metadata"
	"monitor/observability"
	"net"
	"sync/atomic"
	"time"
)

// Run owns the process-level Monitor lifecycle. Leadership changes only
// control the leader-specific services.
func Run(ctx context.Context, configPath, id string) error {
	if id == "" {
		return fmt.Errorf("missing monitor identity")
	}
	config.SetupConfig(configPath, id)
	cfg := &config.CONFIG
	observability.NewFileLogger(cfg.LogPath, "info")
	defer observability.Close()

	server, err := metadata.NewServer(metadata.ServerConfig{DataDir: cfg.DataDir, Name: cfg.EtcdName, InitialCluster: cfg.EtcdInitialCluster, AdvertiseClient: cfg.EtcdACUrls, AdvertisePeer: cfg.EtcdAPUrls, ListenClient: cfg.EtcdLCUrls, ListenPeer: cfg.EtcdLPUrls})
	if err != nil {
		return fmt.Errorf("start embedded etcd: %w", err)
	}
	defer server.Close()
	timer := time.NewTimer(42 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("timed out waiting for embedded etcd")
	case err := <-server.Err():
		return fmt.Errorf("embedded etcd startup: %w", err)
	case <-server.Server.ReadyNotify():
	}

	// Use the local etcd member so a paused peer cannot pin this Monitor's
	// client connection. Embedded etcd still checks quorum for all writes.
	client, err := metadata.NewEtcdClient(cfg.EtcdACUrls)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := client.BootstrapChunkIDs(ctx); err != nil {
		return fmt.Errorf("load chunk ID allocator: %w", err)
	}
	if err := StartConfigSync(ctx, client, cfg.HostName); err != nil {
		return fmt.Errorf("load initial cluster configuration: %w", err)
	}
	var active atomic.Value
	active.Store((*cluster.Cluster)(nil))
	metrics := observability.NewMetrics()
	startObservability(ctx, cfg, metrics, func() *cluster.Cluster { return active.Load().(*cluster.Cluster) })
	election := coordination.NewLeaderElection(client, cfg.ElectionMasterKey, cfg.HostName,
		func(id string, term context.Context, fenced *metadata.EtcdClient) {
			state := cluster.New(fenced, cfg.Monitors)
			active.Store(state)
			defer active.Store((*cluster.Cluster)(nil))
			serveLeader(id, term, net.JoinHostPort(cfg.Address, fmt.Sprint(cfg.Port)), fenced, state, metrics)
		}, FollowerCallback)
	return election.Run(ctx)
}
