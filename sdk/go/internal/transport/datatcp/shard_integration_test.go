//go:build integration

package datatcp

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

func TestLiveShardEndpointDoesNotForward(t *testing.T) {
	pairs := strings.Fields(os.Getenv("OMNISTORE_TEST_SHARD_PAIRS"))
	if len(pairs) == 0 {
		t.Skip("requires the two-shard node launcher integration test")
	}
	pgID, err := strconv.ParseUint(os.Getenv("OMNISTORE_TEST_PG"), 10, 64)
	if err != nil || pgID > 1 || len(pairs) != 2 || pairs[0] == pairs[1] {
		t.Fatalf("invalid test PG or shard pairs: PG %d, pairs %q", pgID, pairs)
	}
	chunkID := []string{"route-b", "route-a"}[pgID]
	want := bytes.Repeat([]byte(chunkID), 512)
	request := &datapb.ReadRequest{PoolId: 1, PgId: pgID, ObjectName: []byte(chunkID), Length: uint64(len(want))}
	client := New(2*time.Second, 5*time.Second, 1)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	read := func(endpoint string) *datapb.ReadReply {
		t.Helper()
		reply := &datapb.ReadReply{}
		if err := client.CallProto(ctx, endpoint, "osd.rpc_service_osd", "process_read", request, reply); err != nil {
			t.Fatalf("PG %d, endpoint %s: %v", pgID, endpoint, err)
		}
		return reply
	}
	const (
		pgNotLeader = -135
		pgNotFound  = -144
	)
	var leader string
	for _, pair := range pairs {
		right, wrong, ok := strings.Cut(pair, ",")
		if !ok || right == "" || wrong == "" || right == wrong {
			t.Fatalf("invalid shard pair %q", pair)
		}
		reply := read(right)
		switch {
		case reply.State == 0 && bytes.Equal(reply.Data, want):
			if leader != "" {
				t.Fatalf("PG %d served from two replicas: %s and %s", pgID, leader, right)
			}
			leader = right
		case reply.State == pgNotLeader && len(reply.Data) == 0:
		default:
			t.Fatalf("PG %d on its owning shard %s: state %d, payload matches=%v", pgID, right, reply.State, bytes.Equal(reply.Data, want))
		}
		if reply := read(wrong); reply.State != pgNotFound || len(reply.Data) != 0 {
			t.Fatalf("PG %d on the wrong shard %s: state %d, payload bytes %d", pgID, wrong, reply.State, len(reply.Data))
		}
		write := &datapb.WriteRequest{PoolId: 1, PgId: pgID, ObjectName: []byte(chunkID), Data: []byte("wrong-shard")}
		writeReply := &datapb.WriteReply{}
		if err := client.CallProto(ctx, wrong, "osd.rpc_service_osd", "process_write", write, writeReply); err != nil {
			t.Fatalf("PG %d, wrong shard %s write: %v", pgID, wrong, err)
		}
		if writeReply.State != pgNotFound {
			t.Fatalf("PG %d, wrong shard %s write returned %d, want %d", pgID, wrong, writeReply.State, pgNotFound)
		}
	}
	if leader == "" {
		t.Fatalf("PG %d did not serve data from either owning shard", pgID)
	}
	if reply := read(leader); reply.State != 0 || !bytes.Equal(reply.Data, want) {
		t.Fatalf("PG %d after the wrong shard write: state %d, original payload matches=%v", pgID, reply.State, bytes.Equal(reply.Data, want))
	}
}
