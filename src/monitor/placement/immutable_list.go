package placement

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"monitor/metadata"
	msg "monitor/transport/protocol/generated"
	"omnistorage/sdk/go/replicaverify"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxImmutableListPage = 1024
const maxImmutableListPageBytes = 2 << 20

type ImmutableListEntry struct {
	Name string
	Size uint32
}

func immutableListReadyKey(pool uint64) string {
	return fmt.Sprintf("/immutable-list-ready/%d", pool)
}

func ListImmutablePage(ctx context.Context, store *metadata.EtcdClient, pool uint64, prefix, marker string, limit uint32) ([]ImmutableListEntry, string, error) {
	if pool == 0 || limit == 0 || len(prefix) > 65535 || len(marker) > 65535 {
		return nil, "", status.Error(codes.InvalidArgument, "invalid immutable list request")
	}
	ready, _, err := store.GetVersioned(ctx, immutableListReadyKey(pool))
	if err != nil {
		return nil, "", err
	}
	if ready != "1" {
		return nil, "", status.Error(codes.FailedPrecondition, "immutable list backfill is incomplete")
	}
	if limit > maxImmutableListPage {
		limit = maxImmutableListPage
	}
	poolPrefix := immutableListKey(pool, "")
	var after string
	if marker != "" && marker >= prefix {
		after = poolPrefix + marker
	}
	rows, err := store.GetPrefixPage(ctx, poolPrefix+prefix, after, int64(limit)+1)
	if err != nil {
		return nil, "", err
	}
	more := len(rows) > int(limit)
	if more {
		rows = rows[:limit]
	}
	entries := make([]ImmutableListEntry, 0, len(rows))
	pageBytes := 0
	for _, row := range rows {
		size, err := strconv.ParseUint(row.Value, 10, 32)
		if err != nil || size > 4<<20 || !strings.HasPrefix(row.Key, poolPrefix+prefix) || row.Key == poolPrefix {
			return nil, "", status.Error(codes.DataLoss, "invalid immutable list index entry")
		}
		name := strings.TrimPrefix(row.Key, poolPrefix)
		if len(name) > 65535 {
			return nil, "", status.Error(codes.DataLoss, "immutable list index name exceeds marker limit")
		}
		entryBytes := len(name) + 32
		if pageBytes+entryBytes > maxImmutableListPageBytes {
			more = true
			break
		}
		pageBytes += entryBytes
		entries = append(entries, ImmutableListEntry{Name: name, Size: uint32(size)})
	}
	if more {
		return entries, entries[len(entries)-1].Name, nil
	}
	return entries, "", nil
}

func backfillImmutableDecisions(ctx context.Context, store *metadata.EtcdClient, pool uint64) error {
	prefix := fmt.Sprintf("/immutable-decisions/%d/", pool)
	marker := ""
	for {
		rows, err := store.GetPrefixPage(ctx, prefix, marker, 128)
		if err != nil || len(rows) == 0 {
			return err
		}
		for _, row := range rows {
			pg, encodedName, ok := strings.Cut(strings.TrimPrefix(row.Key, prefix), "/")
			_, pgErr := strconv.ParseUint(pg, 10, 64)
			name, decodeErr := base64.RawURLEncoding.DecodeString(encodedName)
			if !ok || pgErr != nil || decodeErr != nil || len(name) == 0 || len(name) > 65535 {
				return fmt.Errorf("invalid immutable decision key %q", row.Key)
			}
			for {
				value, revision, err := store.GetVersioned(ctx, row.Key)
				if err != nil {
					return err
				}
				if revision == 0 {
					break
				}
				var decision immutableDecision
				if err := json.Unmarshal([]byte(value), &decision); err != nil {
					return err
				}
				if decision.State != immutableCommitted {
					break
				}
				if decision.Size > 4<<20 {
					return fmt.Errorf("invalid committed immutable size for key %q", row.Key)
				}
				size := strconv.FormatUint(uint64(decision.Size), 10)
				stored, err := store.CompareAndPutDerived(ctx, row.Key, revision, immutableListKey(pool, string(name)), size, immutableMigrationFence(pool))
				if err != nil {
					return err
				}
				if stored {
					break
				}
			}
			marker = row.Key
		}
	}
}

func backfillPublishedImmutable(ctx context.Context, store *metadata.EtcdClient, pool, pg uint64, entry ImmutableListEntry) error {
	if entry.Name == "" || len(entry.Name) > 65535 || entry.Size > 4<<20 {
		return fmt.Errorf("invalid published immutable list entry")
	}
	key := immutableDecisionKey(pool, pg, entry.Name)
	for {
		value, revision, err := store.GetVersioned(ctx, key)
		if err != nil {
			return err
		}
		size := entry.Size
		if revision != 0 {
			var decision immutableDecision
			if err := json.Unmarshal([]byte(value), &decision); err != nil {
				return err
			}
			switch decision.State {
			case immutableDeleting, immutableDeleted:
				return nil
			case immutableCommitted:
				size = decision.Size
			case immutableReserved:
			default:
				return fmt.Errorf("unknown immutable decision state for published object")
			}
		}
		if size > 4<<20 {
			return fmt.Errorf("invalid committed immutable size")
		}
		stored, err := store.CompareAndPutDerived(ctx, key, revision, immutableListKey(pool, entry.Name), strconv.FormatUint(uint64(size), 10), immutableMigrationFence(pool))
		if stored || err != nil {
			return err
		}
	}
}

func BackfillImmutableList(ctx context.Context, store *metadata.EtcdClient, verifier *replicaverify.Client, poolID uint64) error {
	if poolID == 0 || poolID > 1<<31-1 || verifier == nil {
		return status.Error(codes.InvalidArgument, "invalid immutable list backfill request")
	}
	AllPools.RwMutex.RLock()
	pool := AllPools.pools[PoolID(poolID)]
	if pool == nil {
		AllPools.RwMutex.RUnlock()
		return status.Error(codes.NotFound, "immutable pool not found")
	}
	pool.RwMutex.RLock()
	AllPools.RwMutex.RUnlock()
	if pool.Mode != msg.PoolMode_IMMUTABLE || pool.PGCount == 0 || len(pool.PoolPgMap.PgMap) != pool.PGCount {
		pool.RwMutex.RUnlock()
		return status.Error(codes.FailedPrecondition, "immutable pool placement is incomplete")
	}
	pgIDs := make([]uint64, 0, pool.PGCount)
	for key := range pool.PoolPgMap.PgMap {
		pg, err := strconv.ParseUint(key, 10, 64)
		if err != nil {
			pool.RwMutex.RUnlock()
			return err
		}
		pgIDs = append(pgIDs, pg)
	}
	pool.RwMutex.RUnlock()
	readyKey := immutableListReadyKey(poolID)
	ready, _, err := store.GetVersioned(ctx, readyKey)
	if err != nil || ready == "1" {
		return err
	}
	for _, pg := range pgIDs {
		placement, err := immutablePlacement(poolID, pg, 1)
		if err != nil {
			return err
		}
		endpoints := immutableVerificationEndpoints(int32(placement.OsdList[0]), placement.CoreIndex)
		marker := ""
		for {
			entries, more, err := verifier.ListPublished(ctx, endpoints, poolID, pg, marker, 128)
			if err != nil {
				return fmt.Errorf("enumerate immutable PG %d: %w", pg, err)
			}
			for _, entry := range entries {
				if entry.Name <= marker {
					return fmt.Errorf("immutable PG %d enumeration did not advance", pg)
				}
				if err := backfillPublishedImmutable(ctx, store, poolID, pg, ImmutableListEntry(entry)); err != nil {
					return err
				}
				marker = entry.Name
			}
			if !more {
				break
			}
			if len(entries) == 0 {
				return fmt.Errorf("immutable PG %d returned an empty continuation page", pg)
			}
		}
	}
	if err := backfillImmutableDecisions(ctx, store, poolID); err != nil {
		return err
	}
	return store.Put(ctx, readyKey, "1")
}
