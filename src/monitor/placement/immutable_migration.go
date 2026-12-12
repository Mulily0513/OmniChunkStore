package placement

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"

	"monitor/metadata"
)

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

func exportFencedImmutableDecisions(ctx context.Context, store *metadata.EtcdClient, pool, pg, epoch uint64,
	members []int32, appendRecord func(string, []byte) error) error {
	if pool == 0 || appendRecord == nil {
		return fmt.Errorf("invalid immutable decision export")
	}
	fence := immutableMigrationFence(pool)
	_, revision, err := store.GetVersioned(ctx, fence)
	if err != nil {
		return err
	}
	if revision == 0 {
		return fmt.Errorf("immutable export requires a migration fence")
	}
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
			name, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(row.Key, prefix))
			if err != nil || len(name) == 0 || len(name) > 4096 {
				return fmt.Errorf("invalid immutable migration object key")
			}
			var decision immutableDecision
			if err := json.Unmarshal([]byte(row.Value), &decision); err != nil {
				return err
			}
			encoded, err := encodeMigratedImmutableDecision(decision, epoch, members)
			if err != nil {
				return err
			}
			if err := appendRecord(string(name), encoded); err != nil {
				return err
			}
			after = row.Key
		}
	}
	_, current, err := store.GetVersioned(ctx, fence)
	if err == nil && current != revision {
		return fmt.Errorf("immutable migration fence changed during export")
	}
	return err
}
