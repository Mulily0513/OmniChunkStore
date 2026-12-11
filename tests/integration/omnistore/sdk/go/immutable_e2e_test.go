//go:build integration

package sdk_e2e

import (
	"bytes"
	"context"
	"errors"
	omnistore "omnistorage/sdk/go"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func immutableMonitors() []string {
	if value := os.Getenv("OMNISTORE_E2E_MONITORS"); value != "" {
		return strings.Split(value, ",")
	}
	return []string{"omnistore-monitor-1:3333", "omnistore-monitor-2:3333", "omnistore-monitor-3:3333"}
}

func immutableLargeData() []byte {
	data := make([]byte, int(omnistore.MaxChunkSize))
	for i := range data {
		data[i] = byte((i*29 + i/4096*7) % 251)
	}
	return data
}

func waitImmutableReady(t *testing.T, ctx context.Context, client omnistore.Client) {
	t.Helper()
	// Pool creation persists placement before OSDs asynchronously create their PGs.
	// Probe every PG through List before testing the object contract.
	for {
		_, _, _, err := client.ListChunks(ctx, 2, "bootstrap-", "", 1)
		if err == nil {
			return
		}
		if !errors.Is(err, omnistore.ErrNotFound) && !errors.Is(err, omnistore.ErrUnavailable) {
			t.Fatalf("PG readiness: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("PG readiness timed out: %v", err)
		case <-time.After(time.Second):
		}
	}
}

func TestDockerImmutablePool(t *testing.T) {
	if os.Getenv("OMNISTORE_GO_SDK_E2E") != "1" {
		t.Skip("real Docker cluster required")
	}
	client, err := omnistore.New(omnistore.Config{
		Monitors:      immutableMonitors(),
		DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		DialTimeout:   2 * time.Second, RequestTimeout: 5 * time.Second, MaxRetries: 40,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	waitImmutableReady(t, ctx, client)
	ref := omnistore.ChunkRef{PoolID: 2, ChunkID: "immutable-contract"}
	data := bytes.Repeat([]byte("complete immutable chunk\x00"), 4097)
	for i := 0; i < 2; i++ {
		if err := client.PutChunk(ctx, ref, data); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := client.PutChunk(ctx, ref, []byte("different")); !errors.Is(err, omnistore.ErrConflict) {
		t.Fatalf("conflicting Put: %v", err)
	}
	if _, err := client.WriteAt(ctx, ref, 0, []byte("overwrite")); !errors.Is(err, omnistore.ErrUnsupported) {
		t.Fatalf("WriteAt immutable: %v", err)
	}
	got := make([]byte, len(data))
	if n, err := client.ReadAt(ctx, ref, 0, got); err != nil || n != len(got) || !bytes.Equal(got, data) {
		t.Fatalf("read: %d, %v, data matches=%v", n, err, bytes.Equal(got, data))
	}
	if info, err := client.Stat(ctx, ref); err != nil || info.Size != uint32(len(data)) {
		t.Fatalf("stat: %+v, %v", info, err)
	}
	tail := make([]byte, 16)
	if n, err := client.ReadAt(ctx, ref, uint32(len(data)-3), tail); n != 3 || err != nil || !bytes.Equal(tail[:n], data[len(data)-3:]) {
		t.Fatalf("partial EOF: %d, %v", n, err)
	}
	if os.Getenv("OMNISTORE_IMMUTABLE_AFTER_PRESSURE") == "1" {
		seed := omnistore.ChunkRef{PoolID: 2, ChunkID: "immutable-before-pressure"}
		if err := client.PutChunk(ctx, seed, data); err != nil {
			t.Fatalf("seed recovery probe: %v", err)
		}
	}
	// Independent IDs can be created concurrently, including on different PGs.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := omnistore.ChunkRef{PoolID: 2, ChunkID: "concurrent-" + string(rune('a'+i))}
			if err := client.PutChunk(ctx, id, []byte(id.ChunkID)); err != nil {
				t.Errorf("concurrent Put: %v", err)
			}
		}(i)
	}
	wg.Wait()
	entries, more, _, err := client.ListChunks(ctx, 2, "concurrent-", "", 20)
	if err != nil || more || len(entries) != 8 {
		t.Fatalf("list: %d, %v, %v", len(entries), more, err)
	}
	// Independent clients racing for one ID must not both create different
	// values successfully. Same-value concurrent retries must remain idempotent.
	other, err := omnistore.New(omnistore.Config{
		Monitors: immutableMonitors(), DialTimeout: 2 * time.Second,
		DataTransport:  os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		RequestTimeout: 5 * time.Second, MaxRetries: 40,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for _, same := range []bool{false, true} {
		id := "racing-conflict"
		payloads := [][]byte{[]byte("first"), []byte("second")}
		if same {
			id = "racing-idempotent"
			payloads[1] = payloads[0]
		}
		ref := omnistore.ChunkRef{PoolID: 2, ChunkID: id}
		start := make(chan struct{})
		results := make(chan error, 2)
		for i, writer := range []omnistore.Client{client, other} {
			go func(writer omnistore.Client, data []byte) {
				<-start
				results <- writer.PutChunk(ctx, ref, data)
			}(writer, payloads[i])
		}
		close(start)
		succeeded := 0
		for i := 0; i < 2; i++ {
			if err := <-results; err == nil {
				succeeded++
			} else if same || !errors.Is(err, omnistore.ErrConflict) {
				t.Fatalf("concurrent same-ID Put: %v", err)
			}
		}
		want := 1
		if same {
			want = 2
		}
		if succeeded != want {
			t.Fatalf("same-ID Put successes=%d, want %d", succeeded, want)
		}
		buf := make([]byte, 16)
		n, err := client.ReadAt(ctx, ref, 0, buf)
		if err != nil || (!bytes.Equal(buf[:n], payloads[0]) && !bytes.Equal(buf[:n], payloads[1])) {
			t.Fatalf("concurrent result is not an intact submitted value: %q, %v", buf[:n], err)
		}
	}
	empty := omnistore.ChunkRef{PoolID: 2, ChunkID: "empty"}
	if err := client.PutChunk(ctx, empty, nil); err != nil {
		t.Fatal(err)
	}
	if info, err := client.Stat(ctx, empty); err != nil || info.Size != 0 {
		t.Fatalf("empty: %+v, %v", info, err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if err := client.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Stat(ctx, ref); !errors.Is(err, omnistore.ErrNotFound) {
		t.Fatalf("deleted Stat: %v", err)
	}
	if err := client.PutChunk(ctx, ref, data); !errors.Is(err, omnistore.ErrDeleted) {
		t.Fatalf("resurrection: %v", err)
	}
	absent := omnistore.ChunkRef{PoolID: 2, ChunkID: "delete-before-create"}
	if err := client.Delete(ctx, absent); err != nil {
		t.Fatal(err)
	}
	if err := client.PutChunk(ctx, absent, []byte("late")); !errors.Is(err, omnistore.ErrDeleted) {
		t.Fatalf("late Put: %v", err)
	}
	// Leave a published Chunk and permanent tombstones for the restart check.
	if err := client.PutChunk(ctx, omnistore.ChunkRef{PoolID: 2, ChunkID: "restart-proof"}, []byte("durable")); err != nil {
		t.Fatal(err)
	}
	large := immutableLargeData()
	largeRef := omnistore.ChunkRef{PoolID: 2, ChunkID: "max-size"}
	if err := client.PutChunk(ctx, largeRef, large); err != nil {
		t.Fatal(err)
	}
	gotLarge := make([]byte, len(large))
	if n, err := client.ReadAt(ctx, largeRef, 0, gotLarge); err != nil || n != len(large) || !bytes.Equal(large, gotLarge) {
		t.Fatalf("4 MiB read: %d, %v", n, err)
	}
	if err := client.Delete(ctx, largeRef); err != nil {
		t.Fatal(err)
	}
	// Keep a cross-cluster object alive for the real all-OSD crash below.
	if err := client.PutChunk(ctx, omnistore.ChunkRef{PoolID: 2, ChunkID: "restart-large"}, large); err != nil {
		t.Fatal(err)
	}
}

func TestDockerImmutableUnavailable(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_UNAVAILABLE_CHECK") != "1" {
		t.Skip("runner must first stop one OSD")
	}
	client, err := omnistore.New(omnistore.Config{
		Monitors:    immutableMonitors(),
		DialTimeout: time.Second, RequestTimeout: time.Second, MaxRetries: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	// Keep probe retries in the loop below so each failure reports the
	// original RPC error before SDK routing excludes the failed target.
	probeClient, err := omnistore.New(omnistore.Config{
		Monitors:    immutableMonitors(),
		DialTimeout: time.Second, RequestTimeout: time.Second, MaxRetries: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer probeClient.Close()
	// Confirm the control plane and surviving Primary are reachable. Otherwise
	// a Monitor timeout could make this data-replication test pass vacuously.
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	_, probeErr := probeClient.Stat(probeCtx, omnistore.ChunkRef{PoolID: 2, ChunkID: "restart-proof"})
	probeCancel()
	if probeErr != nil {
		t.Fatalf("surviving Primary/control plane must remain reachable: %v", probeErr)
	}
	for _, id := range []string{"unavailable-a", "unavailable-b", "unavailable-c", "unavailable-d"} {
		probeCtx, probeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		// A failed replication can overlap transport reconnects. Require an
		// actual NotFound response from this ID's surviving Primary, rather than
		// treating the last failed peer dial as evidence that it is unreachable.
		// Keep this bounded; a persistently unavailable Primary still fails.
		attempts := 0
		for {
			attempts++
			_, probeErr = probeClient.Stat(probeCtx, omnistore.ChunkRef{PoolID: 2, ChunkID: id})
			if errors.Is(probeErr, omnistore.ErrNotFound) ||
				(!errors.Is(probeErr, omnistore.ErrUnavailable) && !errors.Is(probeErr, context.DeadlineExceeded)) ||
				probeCtx.Err() != nil {
				break
			}
			t.Logf("Primary probe %s attempt %d: %v", id, attempts, probeErr)
			select {
			case <-probeCtx.Done():
			case <-time.After(100 * time.Millisecond):
			}
		}
		probeCancel()
		if !errors.Is(probeErr, omnistore.ErrNotFound) {
			t.Fatalf("Primary for %s must be reachable before failed replication: %v", id, probeErr)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := client.PutChunk(ctx, omnistore.ChunkRef{PoolID: 2, ChunkID: id}, []byte(id))
		cancel()
		if err == nil {
			t.Fatalf("Put %s reported success while a required replica was stopped", id)
		}
		if !errors.Is(err, omnistore.ErrUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected failure for %s: %v", id, err)
		}
	}
}

func TestDockerImmutableAfterPressure(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_AFTER_PRESSURE") != "1" {
		t.Skip("runner must first finish the pressure workload without restarting OSDs")
	}
	client, err := omnistore.New(omnistore.Config{
		Monitors:    immutableMonitors(),
		DialTimeout: time.Second, RequestTimeout: 2 * time.Second, MaxRetries: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ref := omnistore.ChunkRef{PoolID: 2, ChunkID: "immutable-before-pressure"}
	want := bytes.Repeat([]byte("complete immutable chunk\x00"), 4097)
	got := make([]byte, len(want))
	if count, err := client.ReadAt(ctx, ref, 0, got); err != nil || count != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("read acknowledged object after pressure: %d, %v, matches=%v", count, err, bytes.Equal(got, want))
	}
	ref.ChunkID = "immutable-after-pressure"
	if err := client.PutChunk(ctx, ref, want); err != nil {
		t.Fatalf("write fresh object after pressure: %v", err)
	}
	got = make([]byte, len(want))
	if count, err := client.ReadAt(ctx, ref, 0, got); err != nil || count != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("read fresh object after pressure: %d, %v, matches=%v", count, err, bytes.Equal(got, want))
	}
}

func TestDockerImmutableRestart(t *testing.T) {
	if os.Getenv("OMNISTORE_IMMUTABLE_RESTART_CHECK") != "1" {
		t.Skip("runner must first crash and restart the same three OSDs")
	}
	client, err := omnistore.New(omnistore.Config{
		Monitors:      immutableMonitors(),
		DataTransport: os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"),
		DialTimeout:   2 * time.Second, RequestTimeout: 5 * time.Second, MaxRetries: 40,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	waitImmutableReady(t, ctx, client)
	ref := omnistore.ChunkRef{PoolID: 2, ChunkID: "restart-proof"}
	buf := make([]byte, len("durable"))
	if n, err := client.ReadAt(ctx, ref, 0, buf); err != nil || n != len(buf) || string(buf) != "durable" {
		t.Fatalf("published data after crash: %q, %d, %v", buf, n, err)
	}
	if err := client.PutChunk(ctx, ref, []byte("durable")); err != nil {
		t.Fatal(err)
	}
	if err := client.PutChunk(ctx, ref, []byte("conflict")); !errors.Is(err, omnistore.ErrConflict) {
		t.Fatalf("conflict after crash: %v", err)
	}
	largeRef := omnistore.ChunkRef{PoolID: 2, ChunkID: "restart-large"}
	large := immutableLargeData()
	got := make([]byte, len(large))
	if n, err := client.ReadAt(ctx, largeRef, 0, got); err != nil || n != len(large) || !bytes.Equal(got, large) {
		t.Fatalf("cross-cluster data after crash: n=%d, err=%v", n, err)
	}
	for _, hint := range []int{4096, len(large)} {
		buffer := make([]byte, 0, hint)
		buffered, err := client.ReadChunkInto(ctx, largeRef, 0, uint32(len(large)), buffer)
		if err != nil || !bytes.Equal(buffered, large) {
			t.Fatalf("buffered data after crash (hint=%d): len=%d err=%v", hint, len(buffered), err)
		}
		if hint == len(large) && &buffered[0] != &buffer[:cap(buffer)][0] {
			t.Fatal("buffered recovery read did not reuse sufficient caller capacity")
		}
		if _, err := client.ReadChunk(ctx, ref, 0, uint32(len("durable"))); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buffered, large) {
			t.Fatal("later RPC overwrote caller-owned recovery read")
		}
	}
	// Range results still require successful full-object checksum validation.
	const boundaryOffset = 1024*1024 - 513
	for _, length := range []int{4096, 1024*1024 + 19} {
		rangeData := make([]byte, length)
		if n, err := client.ReadAt(ctx, largeRef, boundaryOffset, rangeData); err != nil || n != len(rangeData) ||
			!bytes.Equal(rangeData, large[boundaryOffset:boundaryOffset+len(rangeData)]) {
			t.Fatalf("cross-cluster range after crash (length=%d): n=%d, err=%v", length, n, err)
		}
	}
	for _, id := range []string{"immutable-contract", "delete-before-create"} {
		ref := omnistore.ChunkRef{PoolID: 2, ChunkID: id}
		if _, err := client.Stat(ctx, ref); !errors.Is(err, omnistore.ErrNotFound) {
			t.Fatalf("tombstone Stat %s: %v", id, err)
		}
		if err := client.PutChunk(ctx, ref, []byte("late")); !errors.Is(err, omnistore.ErrDeleted) {
			t.Fatalf("tombstone retry %s: %v", id, err)
		}
	}
	// A failed/ambiguous Put can be retried with the same content after restart.
	for _, id := range []string{"unavailable-a", "unavailable-b", "unavailable-c", "unavailable-d"} {
		ref := omnistore.ChunkRef{PoolID: 2, ChunkID: id}
		if err := client.PutChunk(ctx, ref, []byte(id)); err != nil {
			t.Fatalf("retry %s: %v", id, err)
		}
		buf := make([]byte, len(id))
		if n, err := client.ReadAt(ctx, ref, 0, buf); err != nil || n != len(buf) || string(buf) != id {
			t.Fatalf("retry read %s: %q, %v", id, buf, err)
		}
	}
}
