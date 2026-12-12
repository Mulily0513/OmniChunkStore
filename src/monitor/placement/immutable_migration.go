package placement

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"monitor/metadata"
)

type migrationReplicaState uint8

const (
	migrationPrepared migrationReplicaState = iota
	migrationPublished
	migrationDeleted
)

type migrationReplicaRecord struct {
	State  migrationReplicaState
	Epoch  uint64
	Size   uint32
	Digest [32]byte
}

func reconcileImmutableMigrationRecord(epoch uint64, members []int32, decision *immutableDecision,
	replicas map[int32]migrationReplicaRecord) ([]byte, error) {
	var identity *migrationReplicaRecord
	var published, deleted bool
	for member, replica := range replicas {
		allowed := false
		for _, expected := range members {
			allowed = allowed || member == expected
		}
		if !allowed || replica.Epoch != epoch || replica.Size > 4<<20 || replica.State > migrationDeleted {
			return nil, fmt.Errorf("invalid immutable inventory record from member %d", member)
		}
		if replica.State == migrationDeleted {
			deleted = true
			continue
		}
		if identity != nil && (identity.Size != replica.Size || identity.Digest != replica.Digest) {
			return nil, fmt.Errorf("conflicting immutable replica identities")
		}
		copy := replica
		identity = &copy
		published = published || replica.State == migrationPublished
	}
	if decision == nil {
		switch {
		case deleted && identity == nil:
			decision = &immutableDecision{Epoch: epoch, State: immutableDeleted}
		case published && !deleted:
			decision = &immutableDecision{Epoch: epoch, State: immutableCommitted, Size: identity.Size, Digest: identity.Digest}
		default:
			return nil, fmt.Errorf("legacy immutable object has no unambiguous decision")
		}
	} else {
		if decision.State != immutableDeleted && identity != nil &&
			(decision.Size != identity.Size || decision.Digest != identity.Digest) {
			return nil, fmt.Errorf("immutable replica identity differs from Monitor decision")
		}
		if decision.State == immutableCommitted && (identity == nil || deleted) {
			return nil, fmt.Errorf("committed immutable decision has missing or deleted payload")
		}
		if decision.State == immutableReserved && (published || deleted) {
			return nil, fmt.Errorf("reserved immutable decision has published or deleted replicas")
		}
		if decision.State == immutableDeleted && identity != nil {
			return nil, fmt.Errorf("deleted immutable decision still has live replicas")
		}
		if decision.State == immutableDeleting {
			pending := make(map[int32]bool, len(decision.PendingDelete))
			for _, member := range decision.PendingDelete {
				pending[member] = true
			}
			for member, replica := range replicas {
				if replica.State != migrationDeleted && !pending[member] {
					return nil, fmt.Errorf("immutable replica %d still has data after acknowledging deletion", member)
				}
			}
		}
	}
	return encodeMigratedImmutableDecision(*decision, epoch, members)
}

func encodeMigratedImmutableDecision(decision immutableDecision, epoch uint64, members []int32) ([]byte, error) {
	if epoch == 0 || decision.Epoch != epoch || decision.Size > 4<<20 || len(members) == 0 {
		return nil, fmt.Errorf("invalid immutable migration placement or identity")
	}
	allowed := make(map[int32]bool, len(members))
	for _, member := range members {
		if member <= 0 || allowed[member] {
			return nil, fmt.Errorf("invalid immutable migration member %d", member)
		}
		allowed[member] = true
	}
	var state byte
	var pending []int32
	switch decision.State {
	case immutableReserved:
		state = 1
	case immutableCommitted:
		state, pending = 2, members
	case immutableDeleting:
		state, pending = 3, decision.PendingDelete
		if len(pending) == 0 {
			return nil, fmt.Errorf("missing immutable cleanup obligations")
		}
	case immutableDeleted:
		state = 4
	default:
		return nil, fmt.Errorf("unknown legacy immutable decision state %d", decision.State)
	}
	if decision.State != immutableDeleting && len(decision.PendingDelete) != 0 {
		return nil, fmt.Errorf("unexpected immutable cleanup obligations")
	}
	encoded := make([]byte, 38+4*len(pending))
	encoded[0], encoded[1] = 2, state
	binary.LittleEndian.PutUint32(encoded[2:6], decision.Size)
	copy(encoded[6:38], decision.Digest[:])
	for index, member := range pending {
		if !allowed[member] {
			return nil, fmt.Errorf("duplicate or foreign immutable pending member %d", member)
		}
		delete(allowed, member)
		binary.LittleEndian.PutUint32(encoded[38+4*index:], uint32(member))
	}
	return encoded, nil
}

type immutableMigrationRecord struct {
	Object string
	Value  []byte
}

type immutableMigrationManifest struct {
	Pool, PG, Epoch uint64
	FenceRevision   int64
	Members         []int32
	Records         []immutableMigrationRecord
	Digest          [32]byte
}

func (manifest immutableMigrationManifest) contentDigest() [32]byte {
	digest := sha256.New()
	_, _ = digest.Write([]byte("omnistore/immutable-migration/v1\x00"))
	writeUint64 := func(value uint64) {
		var encoded [8]byte
		binary.LittleEndian.PutUint64(encoded[:], value)
		_, _ = digest.Write(encoded[:])
	}
	for _, value := range []uint64{manifest.Pool, manifest.PG, manifest.Epoch, uint64(manifest.FenceRevision), uint64(len(manifest.Members))} {
		writeUint64(value)
	}
	for _, member := range manifest.Members {
		writeUint64(uint64(member))
	}
	writeUint64(uint64(len(manifest.Records)))
	for _, record := range manifest.Records {
		writeUint64(uint64(len(record.Object)))
		_, _ = digest.Write([]byte(record.Object))
		writeUint64(uint64(len(record.Value)))
		_, _ = digest.Write(record.Value)
	}
	var result [32]byte
	copy(result[:], digest.Sum(nil))
	return result
}

func persistImmutableMigrationAuthorization(ctx context.Context, store *metadata.EtcdClient,
	manifest immutableMigrationManifest, sealedMembers map[int32][32]byte) error {
	if manifest.Pool == 0 || manifest.FenceRevision <= 0 || manifest.Digest != manifest.contentDigest() {
		return fmt.Errorf("invalid immutable migration manifest")
	}
	if _, err := encodeMigratedImmutableDecision(immutableDecision{Epoch: manifest.Epoch, State: immutableReserved},
		manifest.Epoch, manifest.Members); err != nil {
		return err
	}
	if len(sealedMembers) != len(manifest.Members) {
		return fmt.Errorf("immutable migration requires a durable seal from every member")
	}
	for _, member := range manifest.Members {
		if digest, exists := sealedMembers[member]; !exists || digest != manifest.Digest {
			return fmt.Errorf("missing or conflicting immutable migration seal for member %d", member)
		}
	}
	key, value := immutableMigrationAuthorization(manifest.Pool, manifest.PG, manifest.Epoch, manifest.FenceRevision, manifest.Digest)
	stored, err := store.PutOnceAtRevision(ctx, immutableMigrationFence(manifest.Pool), manifest.FenceRevision, key, value)
	if err != nil {
		return err
	}
	if !stored {
		return fmt.Errorf("immutable migration fence changed or authorization conflicts")
	}
	return nil
}

func immutableMigrationAuthorization(pool, pg, epoch uint64, fenceRevision int64, digest [32]byte) (string, string) {
	return fmt.Sprintf("/immutable-migration-authorizations/%d/%d", pool, pg),
		fmt.Sprintf("%d/%d/%s", epoch, fenceRevision, hex.EncodeToString(digest[:]))
}

func checkImmutableMigrationAuthorization(ctx context.Context, store *metadata.EtcdClient, pool, pg, epoch uint64,
	fenceRevision int64, digest [32]byte) (bool, error) {
	if pool == 0 || epoch == 0 || fenceRevision <= 0 {
		return false, fmt.Errorf("invalid immutable migration authorization scope")
	}
	key, value := immutableMigrationAuthorization(pool, pg, epoch, fenceRevision, digest)
	return store.MatchesAtRevision(ctx, immutableMigrationFence(pool), fenceRevision, key, value)
}

func exportFencedImmutableDecisions(ctx context.Context, store *metadata.EtcdClient, pool, pg, epoch uint64,
	members []int32, inventories map[int32]map[string]migrationReplicaRecord,
	fenceRevision int64, deliver func(immutableMigrationManifest) error) error {
	if pool == 0 || deliver == nil {
		return fmt.Errorf("invalid immutable decision export")
	}
	if _, err := encodeMigratedImmutableDecision(immutableDecision{Epoch: epoch, State: immutableReserved}, epoch, members); err != nil {
		return err
	}
	fence := immutableMigrationFence(pool)
	_, revision, err := store.GetVersioned(ctx, fence)
	if err != nil {
		return err
	}
	if revision == 0 || revision != fenceRevision {
		return fmt.Errorf("immutable export requires the original migration fence")
	}
	if len(inventories) != len(members) {
		return fmt.Errorf("immutable export requires an inventory from every member")
	}
	byObject := make(map[string]map[int32]migrationReplicaRecord)
	for _, member := range members {
		inventory, exists := inventories[member]
		if !exists {
			return fmt.Errorf("missing immutable inventory for member %d", member)
		}
		for name, record := range inventory {
			if len(name) == 0 || len(name) > 4096 {
				return fmt.Errorf("invalid immutable inventory object name")
			}
			if byObject[name] == nil {
				byObject[name] = make(map[int32]migrationReplicaRecord)
			}
			byObject[name][member] = record
		}
	}
	records := make(map[string][]byte)
	prefix := immutableDecisionKey(pool, pg, "")
	for after := ""; ; {
		rows, err := store.GetPrefixPage(ctx, prefix, after, 128)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			encodedName := strings.TrimPrefix(row.Key, prefix)
			name, err := base64.RawURLEncoding.DecodeString(encodedName)
			if err != nil || len(name) == 0 || len(name) > 4096 || base64.RawURLEncoding.EncodeToString(name) != encodedName {
				return fmt.Errorf("invalid immutable migration object key")
			}
			var decision immutableDecision
			if err := json.Unmarshal([]byte(row.Value), &decision); err != nil {
				return err
			}
			object := string(name)
			encoded, err := reconcileImmutableMigrationRecord(epoch, members, &decision, byObject[object])
			if err != nil {
				return fmt.Errorf("reconcile immutable object %q: %w", object, err)
			}
			records[object] = encoded
			delete(byObject, object)
			after = row.Key
		}
	}
	for object, replicas := range byObject {
		encoded, err := reconcileImmutableMigrationRecord(epoch, members, nil, replicas)
		if err != nil {
			return fmt.Errorf("reconcile immutable object %q: %w", object, err)
		}
		records[object] = encoded
	}
	names := make([]string, 0, len(records))
	for name := range records {
		names = append(names, name)
	}
	sort.Strings(names)
	manifest := immutableMigrationManifest{
		Pool: pool, PG: pg, Epoch: epoch, FenceRevision: revision,
		Members: append([]int32(nil), members...),
		Records: make([]immutableMigrationRecord, 0, len(records)),
	}
	for _, name := range names {
		manifest.Records = append(manifest.Records, immutableMigrationRecord{Object: name, Value: records[name]})
	}
	manifest.Digest = manifest.contentDigest()
	_, current, err := store.GetVersioned(ctx, fence)
	if err != nil {
		return err
	}
	if current != revision {
		return fmt.Errorf("immutable migration fence changed during export")
	}
	return deliver(manifest)
}
