package placement

import (
	"encoding/binary"
	"encoding/hex"
	"testing"
)

func TestImmutableMigrationManifestDigest(t *testing.T) {
	manifest := immutableMigrationManifest{
		Pool: 11, PG: 3, Epoch: 1, FenceRevision: 42, Members: []int32{3, 5, 7},
		Records: []immutableMigrationRecord{{Object: "a\x00b", Value: []byte{2, 4}}},
	}
	digest := manifest.contentDigest()
	if got := hex.EncodeToString(digest[:]); got != "d957b6c851f80a23ce8ee9be5390fe039f44d17829aa5af7897041219b39389a" {
		t.Fatalf("manifest digest changed: %s", got)
	}
	for _, mutate := range []func(*immutableMigrationManifest){
		func(other *immutableMigrationManifest) { other.FenceRevision++ },
		func(other *immutableMigrationManifest) { other.Epoch++ },
		func(other *immutableMigrationManifest) { other.PG++ },
		func(other *immutableMigrationManifest) { other.Pool++ },
		func(other *immutableMigrationManifest) { other.Members = []int32{5, 3, 7} },
		func(other *immutableMigrationManifest) { other.Records = nil },
		func(other *immutableMigrationManifest) {
			other.Records = []immutableMigrationRecord{{Object: "a\x00", Value: []byte{'b', 2, 4}}}
		},
	} {
		other := manifest
		mutate(&other)
		if other.contentDigest() == digest {
			t.Fatal("digest did not bind manifest content")
		}
	}
}

func TestReconcileImmutableMigrationRecord(t *testing.T) {
	members := []int32{3, 5, 7}
	published := migrationReplicaRecord{State: migrationPublished, Epoch: 1, Size: 42, Digest: [32]byte{0xab}}
	prepared := published
	prepared.State = migrationPrepared
	deleted := migrationReplicaRecord{State: migrationDeleted, Epoch: 1}
	conflicting := prepared
	conflicting.Digest[0]++
	reserved := immutableDecision{Epoch: 1, State: immutableReserved, Size: 42, Digest: published.Digest}
	committed := reserved
	committed.State = immutableCommitted
	tombstone := immutableDecision{Epoch: 1, State: immutableDeleted}
	deleting := immutableDecision{Epoch: 1, State: immutableDeleting, Size: 42, Digest: published.Digest, PendingDelete: []int32{5}}
	for _, testcase := range []struct {
		name     string
		decision *immutableDecision
		replicas map[int32]migrationReplicaRecord
		state    byte
	}{
		{"published without Monitor row", nil, map[int32]migrationReplicaRecord{3: published, 5: prepared}, 2},
		{"tombstone without Monitor row", nil, map[int32]migrationReplicaRecord{3: deleted}, 4},
		{"durable reservation", &reserved, map[int32]migrationReplicaRecord{3: prepared}, 1},
		{"unexplained prepared data", nil, map[int32]migrationReplicaRecord{3: prepared}, 0},
		{"conflicting digests", nil, map[int32]migrationReplicaRecord{3: published, 5: conflicting}, 0},
		{"published and deleted", nil, map[int32]migrationReplicaRecord{3: published, 5: deleted}, 0},
		{"committed but no source", &committed, nil, 0},
		{"completed delete with stale payload", &tombstone, map[int32]migrationReplicaRecord{3: published}, 0},
		{"completed delete with tombstone", &tombstone, map[int32]migrationReplicaRecord{3: deleted}, 4},
		{"pending delete with stale acknowledged member", &deleting, map[int32]migrationReplicaRecord{3: published}, 0},
		{"pending delete with outstanding copy", &deleting, map[int32]migrationReplicaRecord{3: deleted, 5: published}, 3},
	} {
		record, err := reconcileImmutableMigrationRecord(1, members, testcase.decision, testcase.replicas)
		if (testcase.state == 0) != (err != nil) || err == nil && record[1] != testcase.state {
			t.Errorf("%s: state=%x error=%v", testcase.name, record, err)
		}
	}
}

func TestEncodeMigratedImmutableDecision(t *testing.T) {
	members := []int32{3, 5, 7}
	for _, testcase := range []struct {
		state            immutableDecisionState
		wire             byte
		cleanup, pending []int32
	}{
		{immutableReserved, 1, nil, nil},
		{immutableCommitted, 2, nil, members},
		{immutableDeleting, 3, []int32{5, 7}, []int32{5, 7}},
		{immutableDeleted, 4, nil, nil},
	} {
		decision := immutableDecision{Epoch: 1, Size: 42, Digest: [32]byte{0xab},
			State: testcase.state, PendingDelete: testcase.cleanup}
		encoded, err := encodeMigratedImmutableDecision(decision, 1, members)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) != 38+4*len(testcase.pending) || encoded[0] != 2 || encoded[1] != testcase.wire ||
			binary.LittleEndian.Uint32(encoded[2:6]) != decision.Size || encoded[6] != 0xab {
			t.Fatalf("bad migration record for state %d: %x", testcase.state, encoded)
		}
		for index, member := range testcase.pending {
			if got := binary.LittleEndian.Uint32(encoded[38+4*index:]); got != uint32(member) {
				t.Fatalf("pending member: got %d, want %d", got, member)
			}
		}
	}
	for _, decision := range []immutableDecision{
		{Epoch: 2, State: immutableReserved},
		{Epoch: 1, State: 99},
		{Epoch: 1, State: immutableDeleting},
		{Epoch: 1, State: immutableDeleting, PendingDelete: []int32{3, 3}},
		{Epoch: 1, State: immutableDeleting, PendingDelete: []int32{9}},
	} {
		if _, err := encodeMigratedImmutableDecision(decision, 1, members); err == nil {
			t.Fatalf("accepted invalid migration record: %+v", decision)
		}
	}
}
