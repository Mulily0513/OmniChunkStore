/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package main

import (
	"context"
	"flag"
	"monitor/config"
	"monitor/coordination"
	etcdapi "monitor/metadata"
	"monitor/observability"
	monitorserver "monitor/server"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

func waitForShutdownSignal(ctx context.Context, cancel context.CancelFunc) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)

	<-sigChan
	observability.Info(ctx, "server stopped when got stopping signal")
	cancel()
}

func main() {
	configPath := flag.String("conf", "/etc/omnistore/omnistore.json", "path of the config file")
	id := flag.String("id", "", "name of the monitor")
	maxCore := flag.Int("max-core", 1, "max cpu core can be used")
	flag.Parse()

	if *id == "" {
		panic("Missing parameter id")
	}
	runtime.GOMAXPROCS(*maxCore)
	config.SetupConfig(*configPath, *id)

	observability.NewFileLogger(config.CONFIG.LogPath, "info")
	defer observability.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	observability.Info(ctx, "read config file: ", *configPath)
	observability.Info(ctx, "omnistore monitor started with config:", config.CONFIG)

	etcdServer, err := etcdapi.NewServer(&config.CONFIG)
	if err != nil {
		observability.Error(ctx, "create etcd server failed: ", err.Error())
		panic(err.Error())
	}
	defer etcdServer.Close()

	select {
	case <-etcdServer.Server.ReadyNotify():
		observability.Info(ctx, "embedded etcd server started, continue to start etcd client and other services")

		etcdClient, err := etcdapi.NewEtcdClient(config.CONFIG.EtcdServer)
		if err != nil {
			observability.Error(ctx, "failed to start election, error is:", err)
			return
		}

		if err := monitorserver.StartConfigSync(ctx, etcdClient, config.CONFIG.HostName); err != nil {
			observability.Error(ctx, "load initial cluster configuration: ", err)
			return
		}
		monitorserver.StartObservability(ctx)

		electionKey := config.CONFIG.ElectionMasterKey
		leaderElection := coordination.NewLeaderElection(
			etcdClient,
			electionKey,
			config.CONFIG.HostName,
			monitorserver.LeaderCallback,
			monitorserver.FollowerCallback,
		)

		go func() {
			if err := leaderElection.Run(ctx); err != nil {
				observability.Error(ctx, "failed to start election, error is:", err)
			}
		}()

		waitForShutdownSignal(ctx, cancel)

	case <-time.After(42 * time.Second):
		etcdServer.Server.Stop()
		observability.Error(ctx, "too long to start etcd server")

	case err := <-etcdServer.Err():
		observability.Info(ctx, "failed to start etcd server ", err)
	}
}
