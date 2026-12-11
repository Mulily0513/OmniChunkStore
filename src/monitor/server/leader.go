/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package server

import (
	"context"
	"fmt"
	"monitor/config"
	etcdapi "monitor/metadata"
	"monitor/observability"
	osdmanager "monitor/osdmanager"
	"monitor/placement"
	monitorgrpc "monitor/transport/grpc"
	"monitor/transport/protocol/generated"
	"time"

	"omnistorage/sdk/go/replicaverify"
)

// LeaderCallback restores the monitor state and starts leader-only services
// after the election component grants leadership to this monitor.
func LeaderCallback(whoAmI string, ctx context.Context, client *etcdapi.EtcdClient) {
	observability.Info(ctx, "i'm the leader, i'm ", whoAmI)
	osdmanager.LoadOSDMapFromEtcd(ctx, client)
	placement.LoadPoolConfig(ctx, client)
	// Cluster states must be loaded before unprocessed cluster events.
	osdmanager.LoadClusterStates(ctx, client)
	osdmanager.LoadClusterUnprocessedEvent(ctx, client)
	placement.GetOSDTree(ctx, true, false)
	go osdmanager.CheckOsdHeartbeat(ctx, client)
	go osdmanager.OsdTaskrun(ctx, client)
	go osdmanager.UpdateClusterIos(ctx, client)
	verifier := replicaverify.New(3 * time.Second)
	serviceCtx, cancel := context.WithCancel(ctx)
	repairDone := make(chan struct{})
	go func() {
		defer close(repairDone)
		placement.ResumeImmutableRepairs(serviceCtx, client, verifier)
	}()
	go func() {
		monitorgrpc.Start(
			serviceCtx,
			fmt.Sprintf("%s:%d", config.CONFIG.Address, config.CONFIG.Port),
			NewMonitorService(func(requestContext context.Context, request *msg.Request) (*msg.Response, error) {
				return handleRequest(request, requestContext, client, verifier)
			}),
		)
		cancel()
		<-repairDone
		verifier.Close()
	}()
}

// FollowerCallback records the current leader when this Monitor is not the
// active leader. Follower-side behavior belongs to the server lifecycle, not
// to the election mechanism itself.
func FollowerCallback(leaderID string, ctx context.Context) {
	observability.Info(ctx, "i'm the follower, leader is ", leaderID)
}
