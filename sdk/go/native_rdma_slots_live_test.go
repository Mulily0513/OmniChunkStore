//go:build omnistore_rdma && cgo && linux

package omnistore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestLiveRDMASharedReadSlotFallback(t *testing.T) {
	monitor := os.Getenv("OMNISTORE_IMMUTABLE_TEST_MONITOR")
	if monitor == "" || liveHeavyweightTransport() != "rdma" {
		t.Skip("requires an isolated Immutable RDMA cluster")
	}
	pool, err := strconv.ParseUint(os.Getenv("OMNISTORE_IMMUTABLE_TEST_POOL"), 10, 64)
	if err != nil || pool == 0 {
		t.Fatal("requires a dedicated Immutable pool ID")
	}
	client, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: "rdma", NativePayloadSlots: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	reader := client.(NativePageLeaseClient)
	if slots := reader.SharedReadLeaseSlots(); slots != 1 {
		t.Fatalf("shared read slots = %d, want 1", slots)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	writer, err := NewNative(Config{Monitors: []string{monitor}, DataTransport: "rdma"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	probe := NativeChunkRef{PoolID: pool, ChunkID: ^ChunkID(0)}
	ready, stopWaiting := context.WithTimeout(ctx, 10*time.Second)
	defer stopWaiting()
	for {
		_, err := writer.StatChunk(ready, probe)
		if errors.Is(err, ErrNotFound) {
			break
		}
		select {
		case <-ready.Done():
			t.Fatalf("probe PG did not become readable: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	payload := bytes.Repeat([]byte{0xbd, 0x13, 0x29, 0xff}, int(MaxChunkSize)/4)
	const readSize = 1024 * 1024
	payload[readSize], payload[2*readSize] = 0x12, 0x34
	ref, err := writer.PutChunk(ctx, pool, payload)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := writer.DeleteChunk(cleanup, ref); err != nil {
			t.Errorf("delete probe chunk: %v", err)
		}
	})
	check := func(lease PageReadLease, want []byte, native bool) {
		t.Helper()
		if lease.NativeBacked() != native || lease.NativeSlotUnavailable() != !native || PageReadReplyTransport(lease) != "rdma" {
			t.Fatalf("native=%t exhausted=%t transport=%s, want native=%t over RDMA", lease.NativeBacked(), lease.NativeSlotUnavailable(), PageReadReplyTransport(lease), native)
		}
		if err := lease.WithBytes(func(data []byte) error {
			if !bytes.Equal(data, want) {
				t.Error("read lease returned incorrect bytes")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	read := func(offset uint32, native bool) PageReadLease {
		t.Helper()
		lease, err := reader.ReadPageLease(ctx, ref, offset, readSize)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(lease.Close)
		check(lease, payload[offset:offset+readSize], native)
		return lease
	}
	first := read(0, true)
	fallback := read(readSize, false)
	check(first, payload[:readSize], true)
	first.Close()
	read(2*readSize, true)
	check(fallback, payload[readSize:2*readSize], false)
}
