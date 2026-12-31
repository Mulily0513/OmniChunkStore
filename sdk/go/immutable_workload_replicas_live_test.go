//go:build integration

package omnistore

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
)

type workloadReplicaExpectation struct {
	Dataset      string
	Ref          NativeChunkRef
	Size         uint32
	SHA256       string
	Deleted      bool
	MayBeDeleted bool
}

func TestLiveImmutableWorkloadReplicas(t *testing.T) {
	testImmutableWorkloadReplicas(t, "baseline", "active", "recovery", "delete")
}

func TestLiveImmutableBaselineReplicas(t *testing.T) {
	testImmutableWorkloadReplicas(t, "baseline", "delete-target")
}

func testImmutableWorkloadReplicas(t *testing.T, requiredDatasets ...string) {
	t.Helper()
	path := os.Getenv("OMNISTORE_TEST_WORKLOAD_REPLICAS")
	if path == "" {
		t.Skip("requires an isolated workload replica manifest")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var expected []workloadReplicaExpectation
	if err := json.NewDecoder(file).Decode(&expected); err != nil {
		t.Fatal(err)
	}
	mode, monitors := os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"), os.Getenv("OMNISTORE_E2E_MONITORS")
	if len(expected) == 0 || monitors == "" || mode != "rdma" && mode != "tcp" {
		t.Fatal("empty workload manifest or non-strict transport")
	}
	faultOSD, err := strconv.ParseInt(os.Getenv("OMNISTORE_TEST_WORKLOAD_FAULT_OSD"), 10, 32)
	if err != nil || faultOSD < 1 || faultOSD > 3 {
		t.Fatal("the three-replica fixture requires an explicit faulted OSD ID")
	}
	client, err := NewNative(Config{Monitors: strings.Split(monitors, ","), DataTransport: mode, RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sdk := client.(*nativeClient)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	datasets := map[string]int{}
	for _, dataset := range requiredDatasets {
		datasets[dataset] = 0
	}
	baselinePGs := map[uint64]int{}
	observed := map[NativeChunkRef]bool{}
	for _, obj := range expected {
		if _, ok := datasets[obj.Dataset]; !ok {
			t.Fatalf("unexpected dataset %q", obj.Dataset)
		}
		ref := obj.Ref
		if !validNativeRef(ref) || observed[ref] || obj.Size == 0 || obj.Size > MaxChunkSize || len(obj.SHA256) != sha256.Size*2 {
			t.Fatalf("invalid or duplicated manifest object: %+v", obj)
		}
		observed[ref] = true
		targets, err := sdk.place(ctx, ref, "native_read")
		if err != nil || len(targets) != 3 {
			t.Fatalf("%s chunk %d placement = %v: %v", obj.Dataset, ref.ChunkID, targets, err)
		}
		seen := make(map[int32]bool, len(targets))
		for _, target := range targets {
			if target.OSDID < 1 || target.OSDID > 3 || seen[target.OSDID] || target.PoolID != ref.PoolID || target.PGID != targets[0].PGID ||
				target.ImmutableCopies != 3 || target.ImmutableWriteAcks != 3 || target.Erasure.Supported() {
				t.Fatalf("unexpected workload placement: %+v", target)
			}
			seen[target.OSDID] = true
			if err := readWorkloadReplica(ctx, sdk, obj, target); err != nil {
				t.Fatalf("%s pool=%d pg=%d chunk=%d OSD=%d: %v", obj.Dataset, ref.PoolID, target.PGID, ref.ChunkID, target.OSDID, err)
			}
			if obj.Dataset != "active" {
				t.Logf("verified %s pool=%d pg=%d chunk=%d OSD=%d", obj.Dataset, ref.PoolID, target.PGID, ref.ChunkID, target.OSDID)
			}
			datasets[obj.Dataset]++
		}
		if obj.Dataset == "baseline" || obj.Dataset == "delete-target" {
			if obj.Deleted || obj.MayBeDeleted || !seen[int32(faultOSD)] {
				t.Fatalf("%s chunk %d PG %d is not protected on faulted OSD %d", obj.Dataset, ref.ChunkID, targets[0].PGID, faultOSD)
			}
			if obj.Dataset == "baseline" {
				baselinePGs[targets[0].PGID]++
			}
		}
		if obj.Dataset == "delete" {
			if !obj.Deleted || obj.MayBeDeleted {
				t.Fatalf("delete dataset chunk %d must be definitively deleted: %+v", ref.ChunkID, obj)
			}
			for _, target := range targets {
				if err := checkDeletedReplicaNoResurrection(ctx, sdk, obj, target); err != nil {
					t.Fatalf("delete pool=%d pg=%d chunk=%d OSD=%d replay: %v", ref.PoolID, target.PGID, ref.ChunkID, target.OSDID, err)
				}
			}
		}
	}
	for _, dataset := range requiredDatasets {
		if datasets[dataset] < 3 {
			t.Fatalf("no per-replica proof for %s", dataset)
		}
		t.Logf("%s: %d replica observations", dataset, datasets[dataset])
	}
	t.Logf("baseline PG coverage before/after selected phase (OSD %d): %v", faultOSD, baselinePGs)
}

func readWorkloadReplica(ctx context.Context, sdk *nativeClient, obj workloadReplicaExpectation, target routing.Target) error {
	stat := immutable.NativeRequest(target, uint64(obj.Ref.ChunkID), datapb.NativeChunkRequest_STAT)
	var info datapb.NativeChunkReply
	statErr := mapWireError(sdk.call(ctx, target, stat, &info, "native_stat", "stat"))
	read := immutable.NativeRequest(target, uint64(obj.Ref.ChunkID), datapb.NativeChunkRequest_READ)
	read.Length = uint64(obj.Size)
	var content datapb.NativeChunkReply
	readErr := mapWireError(sdk.call(ctx, target, read, &content, "native_read", "read"))
	return checkWorkloadReplica(obj, info.GetSize_(), statErr, content.GetData(), readErr)
}

func checkWorkloadReplica(obj workloadReplicaExpectation, size uint32, statErr error, content []byte, readErr error) error {
	if (obj.Deleted || obj.MayBeDeleted) && errors.Is(statErr, ErrNotFound) && errors.Is(readErr, ErrNotFound) && len(content) == 0 {
		return nil
	}
	if obj.Deleted {
		return fmt.Errorf("acknowledged deletion must be absent; stat=%v read=%v", statErr, readErr)
	}
	if errors.Is(readErr, ErrCorrupt) {
		return fmt.Errorf("replica rejected corrupt contents: %w", readErr)
	}
	if statErr != nil || readErr != nil || size != obj.Size || len(content) != int(obj.Size) || fmt.Sprintf("%x", sha256.Sum256(content)) != obj.SHA256 {
		return fmt.Errorf("replica contents differ: size=%d received=%d expected=%d stat=%v read=%v", size, len(content), obj.Size, statErr, readErr)
	}
	return nil
}

func checkDeletedReplicaNoResurrection(ctx context.Context, sdk *nativeClient, obj workloadReplicaExpectation, target routing.Target) error {
	payload := []byte("late-put-resurrection-check")
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
	put := immutable.NativeRequest(target, uint64(obj.Ref.ChunkID), datapb.NativeChunkRequest_PUT)
	put.Data = payload
	put.Crc32CLe = crc[:]
	var reply datapb.NativeChunkReply
	err := mapWireError(sdk.call(ctx, target, put, &reply, "native_put", "put"))
	return checkDeletedReplayError(err)
}

func checkDeletedReplayError(err error) error {
	if !errors.Is(err, ErrDeleted) {
		return fmt.Errorf("deleted tombstone did not reject late PUT replay with ErrDeleted: %v", err)
	}
	return nil
}

func TestWorkloadReplicaOracleRejectsCorruption(t *testing.T) {
	data := []byte("intact")
	obj := workloadReplicaExpectation{Size: uint32(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	if err := checkWorkloadReplica(obj, obj.Size, nil, data, nil); err != nil {
		t.Fatal(err)
	}
	if err := checkWorkloadReplica(obj, obj.Size, nil, []byte("broken"), nil); err == nil {
		t.Fatal("secondary corruption was masked by healthy read")
	}
	obj.Deleted = true
	if err := checkWorkloadReplica(obj, obj.Size, nil, data, nil); err == nil {
		t.Fatal("secondary resurrected deleted data")
	}
	if err := checkWorkloadReplica(obj, 0, ErrNotFound, nil, ErrNotFound); err != nil {
		t.Fatal(err)
	}
	if err := checkDeletedReplayError(ErrDeleted); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []error{nil, ErrNotFound, ErrConflict, ErrUnavailable} {
		if err := checkDeletedReplayError(bad); err == nil {
			t.Fatalf("accepted non-tombstone replay result: %v", bad)
		}
	}
}
