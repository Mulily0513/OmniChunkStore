package placement

import (
	"context"
	"encoding/json"
	"errors"

	"monitor/metadata"
)

func beginImmutableDelete(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string, epoch uint64, members []int32) (immutableDecision, error) {
	return changeImmutableDelete(ctx, store, pool, pg, object, epoch, func(current immutableDecision) (immutableDecision, error) {
		return current.beginDelete(members)
	})
}

func acknowledgeImmutableDelete(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string, epoch uint64, member int32) (immutableDecision, error) {
	return changeImmutableDelete(ctx, store, pool, pg, object, epoch, func(current immutableDecision) (immutableDecision, error) {
		if current.State != immutableDeleting && current.State != immutableDeleted {
			return current, errors.New("immutable deletion has not started")
		}
		return current.acknowledgeDelete(member), nil
	})
}

func changeImmutableDelete(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string, epoch uint64,
	change func(immutableDecision) (immutableDecision, error)) (immutableDecision, error) {
	if pool == 0 || object == "" || epoch == 0 {
		return immutableDecision{}, errors.New("invalid immutable deletion identity")
	}
	key := immutableDecisionKey(pool, pg, object)
	for {
		encoded, revision, err := store.GetVersioned(ctx, key)
		if err != nil {
			return immutableDecision{}, err
		}
		current := immutableDecision{Epoch: epoch}
		if revision != 0 {
			if err := json.Unmarshal([]byte(encoded), &current); err != nil {
				return immutableDecision{}, err
			}
			if current.Epoch != epoch {
				return immutableDecision{}, errors.New("stale immutable placement epoch")
			}
		}
		next, err := change(current)
		if err != nil {
			return immutableDecision{}, err
		}
		value, err := json.Marshal(next)
		if err != nil {
			return immutableDecision{}, err
		}
		if string(value) == encoded {
			return next, nil
		}
		var stored bool
		if next.State == immutableDeleted {
			stored, err = store.CompareAndPutIndexed(ctx, key, revision, string(value), immutableListKey(pool, object), nil, immutableMigrationFence(pool))
		} else {
			stored, err = store.CompareAndPut(ctx, key, revision, string(value), immutableMigrationFence(pool))
		}
		if stored || err != nil {
			return next, err
		}
	}
}
