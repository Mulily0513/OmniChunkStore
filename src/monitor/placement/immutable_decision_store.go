package placement

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"monitor/metadata"
	msg "monitor/transport/protocol/generated"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func immutableDecisionKey(pool, pg uint64, object string) string {
	return fmt.Sprintf("/immutable-decisions/%d/%d/%s", pool, pg, base64.RawURLEncoding.EncodeToString([]byte(object)))
}

func getImmutableDecision(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string, epoch uint64) (immutableDecision, bool, error) {
	if pool == 0 || object == "" || epoch == 0 {
		return immutableDecision{}, false, errors.New("invalid immutable query identity")
	}
	encoded, revision, err := store.GetVersioned(ctx, immutableDecisionKey(pool, pg, object))
	if err != nil || revision == 0 {
		return immutableDecision{}, false, err
	}
	var decision immutableDecision
	if err := json.Unmarshal([]byte(encoded), &decision); err != nil {
		return immutableDecision{}, false, err
	}
	if decision.Epoch != epoch {
		return immutableDecision{}, false, errors.New("stale immutable placement epoch")
	}
	if decision.State < immutableReserved || decision.State > immutableDeleted {
		return immutableDecision{}, false, errors.New("unknown immutable decision state")
	}
	return decision, true, nil
}

func immutablePlacement(poolID, pgID, epoch uint64) (PGConfig, error) {
	if poolID == 0 || poolID > 1<<31-1 || epoch != 1 {
		return PGConfig{}, errors.New("invalid immutable placement identity")
	}
	AllPools.RwMutex.RLock()
	pool := AllPools.pools[PoolID(poolID)]
	if pool == nil {
		AllPools.RwMutex.RUnlock()
		return PGConfig{}, errors.New("immutable pool not found")
	}
	pool.RwMutex.RLock()
	AllPools.RwMutex.RUnlock()
	defer pool.RwMutex.RUnlock()
	if pool.Mode != msg.PoolMode_IMMUTABLE {
		return PGConfig{}, errors.New("pool is not immutable")
	}
	pg, exists := pool.PoolPgMap.PgMap[strconv.FormatUint(pgID, 10)]
	if !exists || len(pg.OsdList) == 0 || len(pg.NewOsdList) != 0 {
		return PGConfig{}, errors.New("immutable PG has no fixed placement")
	}
	pg.immutableMinCopy = pool.ImmutableMinCopy
	if pg.immutableMinCopy == 0 {
		pg.immutableMinCopy = len(pg.OsdList)
	}
	if pg.immutableMinCopy < 1 || pg.immutableMinCopy > len(pg.OsdList) {
		return PGConfig{}, errors.New("invalid immutable minimum copy count")
	}
	pg.OsdList = append([]int(nil), pg.OsdList...)
	return pg, nil
}

func verifyAndCommitImmutable(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string,
	identity immutableDecision, verify func(context.Context, int32, uint32, int32, immutableDecision) error) (immutableDecision, error) {
	placement, err := immutablePlacement(pool, pg, identity.Epoch)
	if err != nil {
		return immutableDecision{}, err
	}
	existing, found, err := getImmutableDecision(ctx, store, pool, pg, object, identity.Epoch)
	if err != nil {
		return immutableDecision{}, err
	}
	if !found || existing.Digest != identity.Digest || existing.Size != identity.Size || existing.State == immutableDeleted {
		return immutableDecision{}, errors.New("no matching immutable reservation")
	}
	if existing.State == immutableCommitted {
		return existing, nil
	}
	members := make([]int32, 0, len(placement.OsdList))
	receipts := make([]int32, 0, len(placement.OsdList))
	for _, member := range placement.OsdList {
		members = append(members, int32(member))
	}
	results := make([]chan error, len(members))
	for index, member := range members {
		results[index] = make(chan error, 1)
		go func(member int32, result chan<- error) {
			result <- verify(ctx, member, placement.CoreIndex, members[0], existing)
		}(member, results[index])
	}
	var firstErr error
	for index, result := range results {
		if err := <-result; err == nil {
			receipts = append(receipts, members[index])
		} else if firstErr == nil {
			firstErr = fmt.Errorf("verify immutable replica %d: %w", members[index], err)
		}
	}
	if len(receipts) < placement.immutableMinCopy {
		return immutableDecision{}, firstErr
	}
	if err := ctx.Err(); err != nil {
		return immutableDecision{}, err
	}
	current, err := immutablePlacement(pool, pg, identity.Epoch)
	if err != nil {
		return immutableDecision{}, err
	}
	if current.CoreIndex != placement.CoreIndex || current.immutableMinCopy != placement.immutableMinCopy || len(current.OsdList) != len(placement.OsdList) {
		return immutableDecision{}, errors.New("immutable placement changed during verification")
	}
	for index, member := range current.OsdList {
		if member != placement.OsdList[index] {
			return immutableDecision{}, errors.New("immutable placement changed during verification")
		}
	}
	return persistImmutableDecision(ctx, store, pool, pg, object, existing, true, members, receipts, placement.immutableMinCopy)
}

func ReserveImmutableDecision(ctx context.Context, store *metadata.EtcdClient, request *msg.ImmutableReserveRequest) (*msg.ImmutableDecisionResult, error) {
	query := request.GetQuery()
	if _, err := immutablePlacement(query.GetPoolId(), query.GetPgId(), query.GetPlacementEpoch()); err != nil {
		return nil, err
	}
	if len(request.GetSha256()) != 32 || len(query.GetObjectId()) == 0 || len(query.GetObjectId()) > 4096 {
		return nil, errors.New("invalid immutable reservation identity")
	}
	identity := immutableDecision{Epoch: query.GetPlacementEpoch(), Size: request.GetSize_()}
	copy(identity.Digest[:], request.GetSha256())
	decision, err := updateImmutableDecision(ctx, store, query.GetPoolId(), query.GetPgId(), string(query.GetObjectId()), identity, false, nil, nil)
	if err != nil {
		return nil, err
	}
	return immutableDecisionResult(decision), nil
}

func QueryImmutableDecision(ctx context.Context, store *metadata.EtcdClient, query *msg.ImmutableDecisionQuery) (*msg.ImmutableDecisionResult, error) {
	if _, err := immutablePlacement(query.GetPoolId(), query.GetPgId(), query.GetPlacementEpoch()); err != nil {
		return nil, err
	}
	decision, found, err := getImmutableDecision(ctx, store, query.GetPoolId(), query.GetPgId(), string(query.GetObjectId()), query.GetPlacementEpoch())
	if err != nil {
		return nil, err
	}
	if !found {
		return &msg.ImmutableDecisionResult{State: msg.ImmutableDecisionResult_MISSING}, nil
	}
	return immutableDecisionResult(decision), nil
}

func immutableDecisionResult(decision immutableDecision) *msg.ImmutableDecisionResult {
	result := &msg.ImmutableDecisionResult{PlacementEpoch: decision.Epoch, Sha256: decision.Digest[:], Size_: decision.Size}
	switch decision.State {
	case immutableReserved:
		result.State = msg.ImmutableDecisionResult_RESERVED
	case immutableCommitted:
		result.State = msg.ImmutableDecisionResult_COMMITTED
		result.DurableReplicaHandoff = decision.DurableReplicaHandoff
	case immutableDeleted:
		result.State = msg.ImmutableDecisionResult_DELETED
	}
	return result
}

func deleteImmutableDecision(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string, epoch uint64) error {
	if pool == 0 || object == "" || epoch == 0 {
		return errors.New("invalid immutable deletion identity")
	}
	key := immutableDecisionKey(pool, pg, object)
	for {
		encoded, revision, err := store.GetVersioned(ctx, key)
		if err != nil {
			return err
		}
		decision := immutableDecision{Epoch: epoch}
		if revision != 0 {
			if err := json.Unmarshal([]byte(encoded), &decision); err != nil {
				return err
			}
			if decision.Epoch != epoch {
				return errors.New("stale immutable placement epoch")
			}
			if decision.State == immutableDeleted {
				return nil
			}
		}
		decision.State = immutableDeleted
		decision.PendingRepair = nil
		value, err := json.Marshal(decision)
		if err != nil {
			return err
		}
		if stored, err := store.CompareAndPut(ctx, key, revision, string(value)); stored || err != nil {
			return err
		}
	}
}

func completeImmutableRepair(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string,
	identity immutableDecision, member int32, verify func(context.Context) error) error {
	if pool == 0 || object == "" || identity.Epoch == 0 || member <= 0 || verify == nil {
		return errors.New("invalid immutable repair completion")
	}
	key := immutableDecisionKey(pool, pg, object)
	for {
		encoded, revision, err := store.GetVersioned(ctx, key)
		if err != nil {
			return err
		}
		if revision == 0 {
			return errors.New("immutable repair decision is missing")
		}
		var current immutableDecision
		if err := json.Unmarshal([]byte(encoded), &current); err != nil {
			return err
		}
		if current.State != immutableCommitted || current.Epoch != identity.Epoch ||
			current.Digest != identity.Digest || current.Size != identity.Size {
			return errors.New("immutable repair identity is no longer committed")
		}
		index := -1
		for pendingIndex, pending := range current.PendingRepair {
			if pending == member {
				index = pendingIndex
				break
			}
		}
		if index < 0 {
			return nil
		}
		if err := verify(ctx); err != nil {
			return err
		}
		current.PendingRepair = append(current.PendingRepair[:index], current.PendingRepair[index+1:]...)
		value, err := json.Marshal(current)
		if err != nil {
			return err
		}
		if stored, err := store.CompareAndPut(ctx, key, revision, string(value)); stored || err != nil {
			return err
		}
	}
}

func updateImmutableDecision(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string,
	identity immutableDecision, commit bool, members, receipts []int32) (immutableDecision, error) {
	return persistImmutableDecision(ctx, store, pool, pg, object, identity, commit, members, receipts, len(members))
}

func persistImmutableDecision(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, object string,
	identity immutableDecision, commit bool, members, receipts []int32, minimum int) (immutableDecision, error) {
	if pool == 0 || object == "" || identity.Epoch == 0 || identity.Size > 4<<20 {
		return immutableDecision{}, errors.New("invalid immutable identity")
	}
	key := immutableDecisionKey(pool, pg, object)
	for {
		encoded, revision, err := store.GetVersioned(ctx, key)
		if err != nil {
			return immutableDecision{}, err
		}
		next := identity
		next.State = immutableReserved
		if revision == 0 {
			if commit {
				return immutableDecision{}, errors.New("immutable reservation is missing")
			}
		} else {
			var existing immutableDecision
			if err := json.Unmarshal([]byte(encoded), &existing); err != nil {
				return immutableDecision{}, err
			}
			if existing.State == immutableDeleted {
				return immutableDecision{}, status.Error(codes.FailedPrecondition, "immutable object was deleted")
			}
			if existing.State != immutableReserved && existing.State != immutableCommitted {
				return immutableDecision{}, errors.New("immutable decision is not writable")
			}
			if existing.Epoch != identity.Epoch || existing.Digest != identity.Digest || existing.Size != identity.Size {
				return immutableDecision{}, status.Error(codes.AlreadyExists, "immutable identity conflicts with existing decision")
			}
			if !commit || existing.State == immutableCommitted {
				return existing, nil
			}
			next, err = existing.commitWithMinimum(identity.Epoch, members, receipts, minimum)
			if err != nil {
				return immutableDecision{}, err
			}
			if minimum < len(members) {
				next.PendingRepair = append([]int32(nil), members...)
				next.DurableReplicaHandoff = true
			}
		}
		value, err := json.Marshal(next)
		if err != nil {
			return immutableDecision{}, err
		}
		stored, err := store.CompareAndPut(ctx, key, revision, string(value))
		if err != nil {
			return immutableDecision{}, err
		}
		if stored {
			return next, nil
		}
	}
}
