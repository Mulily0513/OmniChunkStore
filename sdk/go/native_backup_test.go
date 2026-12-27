package omnistore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"omnistorage/sdk/go/internal/health"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
)

func TestNativeReadRefreshesRouteButDoesNotRetryNotFound(t *testing.T) {
	monitor, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { monitor.Close() })
	state := &fakeMonitorServer{osdPort: 30001, replicaPort: 30002, thirdPort: 30003}
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	monitorpb.RegisterMonitorServiceServer(server, state)
	go server.Serve(monitor)
	api, err := NewNative(Config{Monitors: []string{monitor.Addr().String()}, DataTransport: "tcp", MaxRetries: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var attempts, retries int
	err = api.(*nativeClient).readWithPlacement(ctx, NativeChunkRef{PoolID: 1, ChunkID: 11}, "native_stat", &retries,
		func(_ context.Context, targets []routing.Target, failovers *int) error {
			attempts++
			if len(targets) != 3 {
				t.Fatalf("got %d targets, want 3", len(targets))
			}
			*failovers = 2
			if attempts == 1 {
				return dataStateError("stat", -144)
			}
			return dataStateError("stat", -2)
		})
	if !errors.Is(mapWireError(err), ErrNotFound) {
		t.Fatalf("stat after stale placement: %v", err)
	}
	if calls := state.calls.Load(); calls != 2 {
		t.Fatalf("Monitor returned %d placement snapshots, want 2", calls)
	}
	if attempts != 2 || retries != 5 {
		t.Fatalf("attempts=%d retries=%d, want 2 attempts and 5 retries", attempts, retries)
	}
}

func TestNativeReplicaReadMetricsSeparateFailoverFromBackup(t *testing.T) {
	registry := prometheus.NewRegistry()
	api, err := NewNative(Config{Monitors: []string{"127.0.0.1:1"}, DataTransport: "tcp", MetricsRegisterer: registry})
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	client := api.(*nativeClient)
	targets := []routing.Target{
		{OSDID: 1, Immutable: true},
		{OSDID: 2, Immutable: true},
		{OSDID: 3, Immutable: true},
	}
	var calls int
	retries, err := client.readPolicy.FirstReply(context.Background(), targets, &client.health, 4096, func(context.Context, routing.Target) error {
		calls++
		if calls == 1 {
			return dataStateError("read", -2)
		}
		return nil
	})
	if err != nil || retries != 1 || calls != 2 {
		t.Fatalf("replica calls=%d retries=%d err=%v", calls, retries, err)
	}
	assertReplicaReadAttempts(t, registry, map[string]float64{"initial": 1, "backup": 0, "failover": 1})
}

func assertReplicaReadAttempts(t *testing.T, registry *prometheus.Registry, want map[string]float64) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, family := range families {
		if family.GetName() == "omnistore_sdk_replica_read_attempts_total" {
			for _, metric := range family.GetMetric() {
				if labels := metric.GetLabel(); len(labels) == 1 && labels[0].GetName() == "role" {
					got[labels[0].GetValue()] = metric.GetCounter().GetValue()
				}
			}
		}
	}
	if len(got) != len(want) {
		t.Fatalf("replica attempts = %v, want %v", got, want)
	}
	for role, count := range want {
		if value, ok := got[role]; !ok || value != count {
			t.Fatalf("replica attempts = %v, want %v", got, want)
		}
	}
}

func TestNativeBackupTCPDoesNotWriteDestinationAfterReturn(t *testing.T) {
	listen := func() net.Listener {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { listener.Close() })
		return listener
	}
	primary, backup, third, monitor := listen(), listen(), listen(), listen()
	port := func(listener net.Listener) uint32 { return uint32(listener.Addr().(*net.TCPAddr).Port) }
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	monitorpb.RegisterMonitorServiceServer(server, &fakeMonitorServer{osdPort: port(primary), replicaPort: port(backup), thirdPort: port(third)})
	go server.Serve(monitor)
	registry := prometheus.NewRegistry()
	api, err := NewNative(Config{Monitors: []string{monitor.Addr().String()}, DataTransport: "tcp", RequestTimeout: time.Second,
		MetricsRegisterer: registry,
		BackupRead:        BackupReadConfig{Inflight: 1, Delay: 2 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer api.Close()
	native := api.(*nativeClient)
	now := time.Now()
	for osd := int32(1); osd <= 3; osd++ {
		sample, _ := native.health.Begin(osd, health.Read, 0, now.Add(-time.Duration(osd)*time.Millisecond), false)
		sample.Finish(now, health.Success)
	}
	sendPrimary := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(sendPrimary) })
	respond := func(listener net.Listener, wait <-chan struct{}, data string) error {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
			return err
		}
		sequence, method, _, err := readProtoTestRequest(conn)
		if err != nil {
			return err
		}
		if method != "process_native_chunk" {
			return fmt.Errorf("unexpected method %s", method)
		}
		if wait != nil {
			<-wait
		}
		return writeProtoTestResponse(conn, sequence, &datapb.NativeChunkReply{Data: []byte(data)})
	}
	primaryResult, backupResult := make(chan error, 1), make(chan error, 1)
	go func() { primaryResult <- respond(primary, sendPrimary, "late") }()
	go func() { backupResult <- respond(backup, nil, "fast") }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	destination := make([]byte, 4)
	if size, err := native.ReadAt(ctx, NativeChunkRef{PoolID: 1, ChunkID: 11}, 0, destination); size != 4 || err != nil || string(destination) != "fast" {
		t.Fatalf("read = %d, %q, %v", size, destination, err)
	}
	copy(destination, "user")
	release.Do(func() { close(sendPrimary) })
	if err := api.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-primaryResult; err != nil {
		t.Fatal(err)
	}
	if err := <-backupResult; err != nil {
		t.Fatal(err)
	}
	if string(destination) != "user" {
		t.Fatalf("late TCP response overwrote destination: %q", destination)
	}
	assertReplicaReadAttempts(t, registry, map[string]float64{"initial": 1, "backup": 1, "failover": 0})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "omnistore_sdk_backup_reads_total" {
			continue
		}
		counts := map[string]float64{}
		for _, metric := range family.GetMetric() {
			counts[metric.GetLabel()[0].GetValue()] = metric.GetCounter().GetValue()
		}
		if len(counts) != 2 || counts["launched"] != 1 || counts["won"] != 1 {
			t.Fatalf("unexpected backup read metrics: %v", counts)
		}
		return
	}
	t.Fatal("backup read metric missing")
}
