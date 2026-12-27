package omnistore

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

func TestLiveBackupReadWithPausedPrimary(t *testing.T) {
	if os.Getenv("OMNISTORE_BACKUP_TEST_PEER_PID") == "" {
		t.Skip("requires an isolated three-replica cluster and dedicated pausable OSD")
	}
	parse := func(name string) int {
		t.Helper()
		value, err := strconv.ParseInt(os.Getenv(name), 10, 32)
		if err != nil || value <= 0 {
			t.Fatalf("invalid %s", name)
		}
		return int(value)
	}
	pool := uint64(parse("OMNISTORE_IMMUTABLE_TEST_POOL"))
	osd := int32(parse("OMNISTORE_BACKUP_TEST_OSD"))
	pid := parse("OMNISTORE_BACKUP_TEST_PEER_PID")
	if pid <= 1 || pid == os.Getpid() || pid == os.Getppid() {
		t.Fatal("requires a dedicated peer PID")
	}
	peer, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" {
		t.Fatal("requires an isolated monitor")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	open := func(t *testing.T, budget int32) *nativeClient {
		t.Helper()
		api, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: liveHeavyweightTransport(), RequestTimeout: 3 * time.Second,
			BackupRead: BackupReadConfig{Inflight: budget, Delay: 5 * time.Millisecond}})
		if err != nil {
			t.Fatal(err)
		}
		return api.(*nativeClient)
	}
	writer := open(t, 0)
	defer writer.Close()
	probe := NativeChunkRef{PoolID: pool, ChunkID: ^ChunkID(0)}
	targets, err := writer.place(ctx, probe, "native_stat")
	if err != nil || len(targets) != 3 || targets[0].Erasure.Supported() {
		t.Fatalf("expected three replicated targets, got %v: %v", targets, err)
	}
	ready, stopWaiting := context.WithTimeout(ctx, 10*time.Second)
	defer stopWaiting()
	for _, target := range targets {
		for {
			request := immutable.NativeRequest(target, uint64(probe.ChunkID), datapb.NativeChunkRequest_STAT)
			var reply datapb.NativeChunkReply
			err := writer.call(ready, target, request, &reply, "native_stat", "stat")
			if reply.GetState() == -int32(syscall.ENOENT) {
				break
			}
			select {
			case <-ready.Done():
				t.Fatalf("OSD %d did not activate the PG: %v", target.OSDID, err)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	payload := bytes.Repeat([]byte{0xbd, 0x13, 0x29, 0xff}, int(MaxChunkSize)/4)
	ref, err := writer.PutChunk(ctx, pool, payload)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := writer.DeleteChunk(ctx, ref); err != nil {
			t.Errorf("delete probe chunk: %v", err)
		}
	}()
	for _, hedged := range []bool{false, true} {
		name, budget := "off", int32(0)
		if hedged {
			name, budget = "on", 1
		}
		if !t.Run(name, func(t *testing.T) {
			reader := open(t, budget)
			defer reader.Close()
			targets, err := reader.place(ctx, ref, "native_read")
			if err != nil || len(targets) != 3 || targets[0].Erasure.Supported() {
				t.Fatalf("expected three replicated targets, got %v: %v", targets, err)
			}
			chosen := false
			for _, target := range targets {
				request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_STAT)
				var reply datapb.NativeChunkReply
				if err := reader.call(ctx, target, request, &reply, "native_stat", "stat"); err != nil {
					t.Fatalf("warm OSD %d: %v", target.OSDID, err)
				}
				now := time.Now()
				elapsed := 2 * time.Millisecond
				if target.OSDID == osd {
					chosen, elapsed = true, time.Millisecond
				}
				reader.health.BeginRequired(target.OSDID, health.Read, 0, now.Add(-elapsed)).Finish(now, health.Success)
			}
			if !chosen {
				t.Fatalf("OSD %d is not in placement", osd)
			}
			launched, won := 0, 0
			reader.hedges.OnLaunch = func() { launched++ }
			reader.hedges.OnWin = func() { won++ }
			if err := peer.Signal(syscall.SIGSTOP); err != nil {
				t.Fatal(err)
			}
			defer peer.Signal(syscall.SIGCONT)
			const pause = 200 * time.Millisecond
			destination := make([]byte, len(payload))
			resume := make(chan error, 1)
			if !hedged {
				timer := time.AfterFunc(pause, func() { resume <- peer.Signal(syscall.SIGCONT) })
				defer timer.Stop()
			}
			started := time.Now()
			count, err := reader.ReadAt(ctx, ref, 0, destination)
			elapsed := time.Since(started)
			if err != nil || count != len(payload) || !bytes.Equal(destination, payload) {
				t.Fatalf("read after pausing chosen primary: size=%d err=%v", count, err)
			}
			if hedged {
				if launched != 1 || won != 1 {
					t.Fatalf("expected one backup winner, launched=%d won=%d", launched, won)
				}
			} else if elapsed < pause-20*time.Millisecond || launched != 0 || won != 0 {
				t.Fatalf("expected primary to wait for resume, elapsed=%s launched=%d won=%d", elapsed, launched, won)
			} else if err := <-resume; err != nil {
				t.Fatal(err)
			}
			for index := range destination {
				destination[index] = 0x55
			}
			if err := peer.Signal(syscall.SIGCONT); err != nil {
				t.Fatal(err)
			}
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
			for index, value := range destination {
				if value != 0x55 {
					t.Fatalf("late completion modified caller byte %d", index)
				}
			}
			t.Logf("transport=%s payload=%d backup=%s elapsed=%s launched=%d won=%d", liveHeavyweightTransport(), len(payload), name, elapsed, launched, won)
		}) {
			return
		}
	}
}
