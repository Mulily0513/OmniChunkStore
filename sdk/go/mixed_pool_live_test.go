//go:build integration

package omnistore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestLiveMixedPoolIsolation(t *testing.T) {
	immutablePool := os.Getenv("OMNISTORE_TEST_ISOLATION_POOL_ID")
	if immutablePool == "" {
		t.Skip("requires an isolated dual-pool cluster")
	}
	immutableID, err := strconv.ParseUint(immutablePool, 10, 64)
	if err != nil || immutableID == 0 {
		t.Fatalf("invalid Immutable pool ID %q: %v", immutablePool, err)
	}
	mutableID, err := strconv.ParseUint(os.Getenv("OMNISTORE_E2E_POOL_ID"), 10, 64)
	if err != nil || mutableID == 0 || mutableID == immutableID {
		t.Fatalf("invalid Mutable pool ID %d: %v", mutableID, err)
	}
	monitors, transport := os.Getenv("OMNISTORE_E2E_MONITORS"), os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT")
	if monitors == "" || (transport != "tcp" && transport != "rdma") {
		t.Fatal("requires explicit transport and Monitor endpoints")
	}
	cfg := Config{Monitors: strings.Split(monitors, ","), DataTransport: transport, RequestTimeout: 5 * time.Second}
	mutable, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer mutable.Close()
	native, err := NewNative(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	immutableData, mutableData := []byte("immutable pool data"), []byte("different mutable pool data")
	nativeRef, err := native.PutChunk(ctx, immutableID, immutableData)
	if err != nil || !validNativeRef(nativeRef) || nativeRef.PoolID != immutableID {
		t.Fatalf("Immutable put: %+v, %v", nativeRef, err)
	}
	var objectKey [8]byte
	binary.BigEndian.PutUint64(objectKey[:], uint64(nativeRef.ChunkID))
	mutableRef := ChunkRef{PoolID: mutableID, ChunkID: string(objectKey[:])}
	writeMutable := func() {
		t.Helper()
		if n, err := mutable.WriteAt(ctx, mutableRef, 0, mutableData); err != nil || n != len(mutableData) {
			t.Fatalf("Mutable write: %d, %v", n, err)
		}
	}
	readImmutable := func() {
		t.Helper()
		got := make([]byte, len(immutableData))
		if n, err := native.ReadAt(ctx, nativeRef, 0, got); err != nil || n != len(got) || !bytes.Equal(got, immutableData) {
			t.Fatalf("Immutable read: %d, %v, equal=%v", n, err, bytes.Equal(got, immutableData))
		}
	}
	if _, err := mutable.Stat(ctx, mutableRef); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Immutable Put published a Mutable object: %v", err)
	}
	writeMutable()
	readImmutable()
	if err := mutable.Delete(ctx, mutableRef); err != nil {
		t.Fatal(err)
	}
	if _, err := mutable.Stat(ctx, mutableRef); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Mutable key still exists after delete: %v", err)
	}
	readImmutable()
	writeMutable()
	if err := native.DeleteChunk(ctx, nativeRef); err != nil {
		t.Fatal(err)
	}
	if _, err := native.StatChunk(ctx, nativeRef); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Immutable key still exists after delete: %v", err)
	}
	got := make([]byte, len(mutableData))
	if n, err := mutable.ReadAt(ctx, mutableRef, 0, got); err != nil || n != len(got) || !bytes.Equal(got, mutableData) {
		t.Fatalf("Mutable read after Immutable delete: %d, %v, equal=%v", n, err, bytes.Equal(got, mutableData))
	}
	t.Logf("same binary key %x isolated between Mutable pool %d and Immutable pool %d (%s)", objectKey, mutableID, immutableID, transport)
}
