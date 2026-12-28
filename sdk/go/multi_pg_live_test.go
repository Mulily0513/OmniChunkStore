//go:build integration

package omnistore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

type multiPGRecord struct {
	PG      uint64
	Key     string
	Native  NativeChunkRef
	Digest  [sha256.Size]byte
	Deleted bool
}

type multiPGEndpoint struct {
	Address string
	Port    uint16
}

type multiPGOSD struct {
	ID     int32
	Shards map[string]struct {
		Endpoints []multiPGEndpoint
	}
}

func (osd multiPGOSD) endpoint(t *testing.T, shard int) string {
	t.Helper()
	endpoints := osd.Shards[strconv.Itoa(shard)].Endpoints
	if len(endpoints) != 1 || endpoints[0].Address == "" || endpoints[0].Port == 0 {
		t.Fatalf("unexpected OSD %d shard %d endpoints: %v", osd.ID, shard, endpoints)
	}
	return net.JoinHostPort(endpoints[0].Address, strconv.Itoa(int(endpoints[0].Port)))
}

func multiPGPayload(key string) []byte {
	payload := make([]byte, 2*32768+17)
	for offset := 0; offset < len(payload); offset += sha256.Size {
		block := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", key, offset)))
		copy(payload[offset:], block[:])
	}
	return payload
}

func putMultiPGBatch(t *testing.T, ctx context.Context, clients []*nativeClient, pool uint64, first int) []multiPGRecord {
	t.Helper()
	const batchSize = 8
	var records [batchSize]multiPGRecord
	var failures [batchSize]error
	start := make(chan struct{})
	var ready, workers sync.WaitGroup
	ready.Add(batchSize)
	workers.Add(batchSize)
	for index := range records {
		go func(index int) {
			defer workers.Done()
			key := fmt.Sprintf("multi-pg-%d", first+index)
			payload := multiPGPayload(key)
			client := clients[index%len(clients)]
			ready.Done()
			<-start
			ref, err := client.PutChunk(ctx, pool, payload)
			if err != nil || !validNativeRef(ref) || ref.PoolID != pool {
				failures[index] = fmt.Errorf("PutChunk %s returned %+v: %v", key, ref, err)
				return
			}
			placement, err := client.base.routing.PlaceChunk(ctx, pool, uint64(ref.ChunkID))
			targets := placement.Replicas()
			if err != nil || !placement.Immutable() || len(targets) != 3 {
				failures[index] = fmt.Errorf("placement for %+v: %v, %v", ref, targets, err)
				return
			}
			records[index] = multiPGRecord{PG: targets[0].PGID, Key: key, Native: ref, Digest: sha256.Sum256(payload)}
		}(index)
	}
	ready.Wait()
	close(start)
	workers.Wait()
	for _, err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	return records[:]
}

func collectImmutableMultiPG(t *testing.T, ctx context.Context, clients []*nativeClient, pool uint64, wanted map[uint64]int) []multiPGRecord {
	t.Helper()
	var records []multiPGRecord
	seen := make(map[ChunkID]bool)
	counts := make(map[uint64]int)
	shards := make(map[int]bool)
	for _, shard := range wanted {
		shards[shard] = true
	}
	covered := 0
	sameShard, differentShards := false, len(shards) == 1
	for len(records) < 512 && (covered < len(wanted) || !sameShard || !differentShards) {
		batch := putMultiPGBatch(t, ctx, clients, pool, len(records))
		batchPGs, batchShards := make(map[uint64]bool), make(map[int]bool)
		for _, record := range batch {
			shard, found := wanted[record.PG]
			if !found || seen[record.Native.ChunkID] {
				t.Fatalf("unexpected PG or reused Chunk ID: %+v", record)
			}
			seen[record.Native.ChunkID] = true
			batchPGs[record.PG], batchShards[shard] = true, true
			counts[record.PG]++
			record.Deleted = counts[record.PG] == 2
			if record.Deleted {
				covered++
			}
			records = append(records, record)
		}
		sameShard = sameShard || len(batchPGs) > len(batchShards)
		differentShards = differentShards || len(batchShards) > 1
		t.Logf("Immutable concurrent Put: requests=%d distinct_pgs=%d distinct_shards=%d sdk_clients=%d", len(batch), len(batchPGs), len(batchShards), len(clients))
	}
	if covered != len(wanted) || !sameShard || !differentShards {
		t.Fatalf("Immutable concurrent Put coverage: paired_pgs=%d/%d same_shard=%v cross_shard=%v", covered, len(wanted), sameShard, differentShards)
	}
	return records
}

func TestLiveMultiPG(t *testing.T) {
	manifest := os.Getenv("OMNISTORE_MULTI_PG_MANIFEST")
	if manifest == "" {
		t.Skip("requires an isolated integration cluster")
	}
	phase := os.Getenv("OMNISTORE_MULTI_PG_PHASE")
	if phase != "baseline" && phase != "reopen" {
		t.Fatalf("unexpected phase %q", phase)
	}
	var topology struct {
		PoolID uint64 `json:"pool_id"`
		Mode   int    `json:"mode"`
		Groups []struct {
			Shard int
			PGs   []uint64
		} `json:"pgs_by_shard"`
		OSDs []multiPGOSD
	}
	readMultiPGJSON(t, os.Getenv("OMNISTORE_MULTI_PG_TOPOLOGY"), &topology)
	wanted := make(map[uint64]int)
	for _, group := range topology.Groups {
		for _, pg := range group.PGs {
			if _, duplicate := wanted[pg]; duplicate {
				t.Fatalf("PG %d occurs in more than one topology entry", pg)
			}
			wanted[pg] = group.Shard
		}
	}
	if topology.PoolID == 0 || len(wanted) < 2 || len(topology.OSDs) != 3 || (topology.Mode != 0 && topology.Mode != 1) {
		t.Fatalf("invalid topology: %+v", topology)
	}
	dataTransport, monitors := os.Getenv("OMNISTORE_E2E_DATA_TRANSPORT"), os.Getenv("OMNISTORE_E2E_MONITORS")
	if (dataTransport != "tcp" && dataTransport != "rdma") || monitors == "" {
		t.Fatal("requires explicit transport and Monitor endpoints")
	}
	var direct transport.Backend
	if dataTransport == "tcp" {
		direct = datatcp.New(2*time.Second, 5*time.Second, 1)
	} else {
		var err error
		direct, err = datardma.New(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = direct.Close() })
	cfg := Config{Monitors: strings.Split(monitors, ","), DataTransport: dataTransport, RequestTimeout: 5 * time.Second, MaxRetries: 10}
	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Second)
	t.Cleanup(cancel)
	var mutableClients []*client
	var nativeClients []*nativeClient
	for index := 0; index < 2; index++ {
		if topology.Mode == 0 {
			client, err := newClient(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			mutableClients = append(mutableClients, client)
		} else {
			client, err := NewNative(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			nativeClients = append(nativeClients, client.(*nativeClient))
		}
	}

	var records []multiPGRecord
	if phase == "reopen" {
		readMultiPGJSON(t, manifest, &records)
	} else if topology.Mode == 1 {
		records = collectImmutableMultiPG(t, ctx, nativeClients, topology.PoolID, wanted)
	} else {
		counts := make(map[uint64]int)
		for attempt, covered := 0, 0; attempt < 512 && covered < len(wanted); attempt++ {
			key := fmt.Sprintf("multi-pg-%d", attempt)
			placement, err := mutableClients[0].routing.Place(ctx, topology.PoolID, key)
			targets := placement.Replicas()
			if err != nil || placement.Immutable() || len(targets) != 3 {
				t.Fatalf("placement for %s: %v, %v", key, targets, err)
			}
			record := multiPGRecord{PG: targets[0].PGID, Key: key}
			if _, found := wanted[record.PG]; !found {
				t.Fatalf("unexpected PG %d", record.PG)
			}
			if counts[record.PG] == 2 {
				continue
			}
			counts[record.PG]++
			record.Deleted = counts[record.PG] == 2
			if record.Deleted {
				covered++
			}
			record.Digest = sha256.Sum256(multiPGPayload(key))
			records = append(records, record)
		}
	}
	byPG := make(map[uint64][]multiPGRecord)
	for _, record := range records {
		byPG[record.PG] = append(byPG[record.PG], record)
	}
	if len(byPG) != len(wanted) {
		t.Fatalf("covered %d/%d PGs", len(byPG), len(wanted))
	}
	for pg := range wanted {
		if group := byPG[pg]; len(group) < 2 || group[0].Deleted || !group[1].Deleted {
			t.Fatalf("missing live/deleted pair for PG %d", pg)
		}
	}
	if !t.Run("concurrent_io", func(t *testing.T) {
		for pgID, pgRecords := range byPG {
			pg, group := pgID, pgRecords
			t.Run(fmt.Sprintf("shard_%d_pg_%d", wanted[pg], pg), func(t *testing.T) {
				t.Parallel()
				for index, record := range group {
					payload := multiPGPayload(record.Key)
					if sha256.Sum256(payload) != record.Digest {
						t.Fatalf("invalid saved digest for %s", record.Key)
					}
					var read func([]byte) (int, error)
					var remove func() error
					if topology.Mode == 0 {
						client := mutableClients[(pg+uint64(index))%2]
						ref := ChunkRef{PoolID: topology.PoolID, ChunkID: record.Key}
						if phase == "baseline" {
							if n, err := client.WriteAt(ctx, ref, 0, payload); err != nil || n != len(payload) {
								t.Fatalf("write %s = %d, %v", record.Key, n, err)
							}
						}
						read = func(dst []byte) (int, error) { return client.ReadAt(ctx, ref, 0, dst) }
						remove = func() error { return client.Delete(ctx, ref) }
					} else {
						client := nativeClients[(pg+uint64(index))%2]
						read = func(dst []byte) (int, error) { return client.ReadAt(ctx, record.Native, 0, dst) }
						remove = func() error { return client.DeleteChunk(ctx, record.Native) }
					}
					got := make([]byte, len(payload))
					if phase == "baseline" || !record.Deleted {
						if n, err := read(got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
							t.Fatalf("read %s = %d, %v, equal=%v", record.Key, n, err, bytes.Equal(got, payload))
						}
					}
					if record.Deleted {
						if phase == "baseline" {
							if err := remove(); err != nil {
								t.Fatalf("delete %s: %v", record.Key, err)
							}
						}
						if n, err := read(got); n != 0 || !errors.Is(err, ErrNotFound) {
							t.Fatalf("deleted %s read = %d, %v", record.Key, n, err)
						}
					}
					if topology.Mode == 1 {
						checkNativePGReplicas(t, ctx, direct, nativeClients[0], record, payload, topology.OSDs, wanted[pg], index == 0)
					} else if index == 0 && len(topology.Groups) > 1 {
						checkMutablePGShards(t, ctx, direct, topology.PoolID, record, payload, topology.OSDs, wanted[pg])
					}
				}
				writes, reads := len(group), len(group)
				if phase == "reopen" {
					writes, reads = 0, len(group)-1
				}
				t.Logf("SDK coverage: pg=%d shard=%d writes=%d reads=%d deleted_reads=1", pg, wanted[pg], writes, reads)
			})
		}
	}) {
		return
	}
	if phase == "baseline" {
		data, err := json.Marshal(records)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifest, data, 0644); err != nil {
			t.Fatal(err)
		}
		return
	}

	payload := multiPGPayload("post-reopen-new-data")
	got := make([]byte, len(payload))
	if topology.Mode == 0 {
		client := mutableClients[0]
		ref := ChunkRef{PoolID: topology.PoolID, ChunkID: "multi-pg-post-reopen"}
		if n, err := client.WriteAt(ctx, ref, 0, payload); err != nil || n != len(payload) {
			t.Fatalf("new Mutable write after reopen: %d, %v", n, err)
		}
		if n, err := client.ReadAt(ctx, ref, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("new Mutable read after reopen: %d, %v, equal=%v", n, err, bytes.Equal(got, payload))
		}
	} else {
		client := nativeClients[0]
		ref, err := client.PutChunk(ctx, topology.PoolID, payload)
		if err != nil || !validNativeRef(ref) || ref.PoolID != topology.PoolID {
			t.Fatalf("new Immutable write after reopen: %+v, %v", ref, err)
		}
		for _, record := range records {
			if record.Native == ref {
				t.Fatalf("allocator reused post-reopen reference %+v", ref)
			}
		}
		if n, err := client.ReadAt(ctx, ref, 0, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
			t.Fatalf("new Immutable read after reopen: %d, %v, equal=%v", n, err, bytes.Equal(got, payload))
		}
	}
	t.Log("new data written and verified after clean reopen")
}

func readMultiPGJSON(t *testing.T, path string, target interface{}) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, target); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
}
