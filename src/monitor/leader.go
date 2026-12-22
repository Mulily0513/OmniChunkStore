/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package monitor

import (
	"context"
	"monitor/cluster"
	"monitor/config/settings"
	etcdapi "monitor/metadata"
	"monitor/observability"
	"monitor/service"
	monitorgrpc "monitor/transport/grpc"
	"monitor/transport/protocol/generated"
	"sync"
	"time"
)

// serveLeader restores the monitor state and starts leader-only services
// after the election component grants leadership to this monitor.
func serveLeader(whoAmI string, ctx context.Context, address string, client *etcdapi.EtcdClient, state *cluster.Cluster, metrics *observability.Metrics) {
	restoreCtx, stopRestore := context.WithTimeout(ctx, 10*time.Second)
	defer stopRestore()
	observability.Info(ctx, "i'm the leader, i'm ", whoAmI)
	for _, restore := range []func(context.Context) error{
		state.LoadOSDMapFromEtcd, state.LoadPoolConfig,
		state.LoadClusterStates, state.LoadClusterUnprocessedEvent, state.LoadTopology,
	} {
		if err := restore(restoreCtx); err != nil {
			observability.Error(ctx, "restore Monitor leader state: ", err)
			return
		}
	}
	if _, _, err := state.GetOSDTree(restoreCtx, true, false); err != nil {
		observability.Error(ctx, "restore topology: ", err)
		return
	}
	stopRestore()
	term, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for _, worker := range []func(context.Context){
		state.CheckOsdHeartbeat, state.OsdTaskrun, state.UpdateClusterIos,
	} {
		workers.Add(1)
		go func(run func(context.Context)) {
			defer workers.Done()
			run(term)
		}(worker)
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		service.ProbeOSDManagement(term, state, client)
	}()
	managed := settings.New(client)
	monitorgrpc.Start(term, address,
		service.NewMonitorService(metrics, client.AllocateChunkIDRange, func(requestContext context.Context, request *msg.Request) (*msg.Response, error) {
			return service.HandleRequest(request, requestContext, managed, state)
		}),
	)
}

// FollowerCallback records the current leader when this Monitor is not the
// active leader. Follower-side behavior belongs to the server lifecycle, not
// to the election mechanism itself.
func FollowerCallback(leaderID string, ctx context.Context) {
	observability.Info(ctx, "i'm the follower, leader is ", leaderID)
}
