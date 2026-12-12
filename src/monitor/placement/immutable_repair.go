package placement

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"syscall"
	"time"

	"monitor/metadata"
	"monitor/observability"
	msg "monitor/transport/protocol/generated"
	"omnistorage/sdk/go/replicaverify"
)

func ResumeImmutableRepairs(ctx context.Context, store *metadata.EtcdClient, verifier *replicaverify.Client) {
	const prefix = "/immutable-decisions/"
	const batchSize = 64
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var after string
	var auditAfter string
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		auditCtx, cancelAudit := context.WithTimeout(ctx, time.Second)
		auditAfter = auditImmutableReplica(auditCtx, store, verifier, prefix, auditAfter)
		cancelAudit()
		scanCtx, cancelScan := context.WithTimeout(ctx, time.Second)
		entries, err := store.GetPrefixPage(scanCtx, prefix, after, batchSize)
		cancelScan()
		if err != nil {
			if ctx.Err() == nil {
				observability.Info(ctx, "scan immutable repair decisions: ", err)
			}
			continue
		}
		for _, entry := range entries {
			var decision immutableDecision
			if json.Unmarshal([]byte(entry.Value), &decision) != nil ||
				(decision.State != immutableDeleting && (decision.State != immutableCommitted || len(decision.PendingRepair) == 0)) {
				continue
			}
			parts := strings.Split(strings.TrimPrefix(entry.Key, prefix), "/")
			if len(parts) != 3 {
				continue
			}
			pool, poolErr := strconv.ParseUint(parts[0], 10, 64)
			pg, pgErr := strconv.ParseUint(parts[1], 10, 64)
			object, objectErr := base64.RawURLEncoding.DecodeString(parts[2])
			if poolErr != nil || pgErr != nil || objectErr != nil {
				continue
			}
			if decision.State == immutableDeleting {
				deleteCtx, cancelDelete := context.WithTimeout(ctx, 3*time.Second)
				_ = resumeImmutableDelete(deleteCtx, store, verifier, pool, pg, string(object), decision)
				cancelDelete()
				continue
			}
			request := &msg.ImmutableReserveRequest{Query: &msg.ImmutableDecisionQuery{PoolId: pool, PgId: pg,
				PlacementEpoch: decision.Epoch, ObjectId: object}, Sha256: decision.Digest[:], Size_: decision.Size}
			for _, member := range decision.PendingRepair {
				if ctx.Err() != nil {
					return
				}
				repairCtx, cancelRepair := context.WithTimeout(ctx, 3*time.Second)
				_ = VerifyImmutableRepair(repairCtx, store, verifier, request, member)
				cancelRepair()
			}
		}
		after = ""
		if len(entries) == batchSize {
			after = entries[len(entries)-1].Key
		}
	}
}

func auditImmutableReplica(ctx context.Context, store *metadata.EtcdClient, verifier *replicaverify.Client, prefix, after string) string {
	entries, err := store.GetPrefixPage(ctx, prefix, after, 1)
	if err != nil {
		return after
	}
	if len(entries) == 0 {
		return ""
	}
	key := entries[0].Key
	parts := strings.Split(strings.TrimPrefix(key, prefix), "/")
	if len(parts) != 3 {
		return key
	}
	pool, poolErr := strconv.ParseUint(parts[0], 10, 64)
	pg, pgErr := strconv.ParseUint(parts[1], 10, 64)
	object, objectErr := base64.RawURLEncoding.DecodeString(parts[2])
	if poolErr != nil || pgErr != nil || objectErr != nil {
		return key
	}
	encoded, revision, err := store.GetVersioned(ctx, key)
	var decision immutableDecision
	if err != nil || revision == 0 || json.Unmarshal([]byte(encoded), &decision) != nil ||
		decision.State != immutableCommitted || len(decision.PendingRepair) != 0 {
		return key
	}
	placement, err := immutablePlacement(pool, pg, decision.Epoch)
	if err != nil || len(placement.OsdList) == 0 || verifier == nil {
		return key
	}
	primary := int32(placement.OsdList[0])
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) <= 0 {
		return key
	}
	probeBudget := time.Until(deadline) / 2 / time.Duration(len(placement.OsdList))
	for _, osd := range placement.OsdList {
		member := int32(osd)
		endpoints := immutableVerificationEndpoints(member, placement.CoreIndex)
		probeCtx, cancelProbe := context.WithTimeout(ctx, probeBudget)
		err := verifier.Verify(probeCtx, endpoints, pool, pg, decision.Epoch, primary, string(object), decision.Digest, decision.Size)
		cancelProbe()
		if errors.Is(err, syscall.ENOENT) {
			decision.PendingRepair = append(decision.PendingRepair, member)
		}
	}
	if len(decision.PendingRepair) != 0 {
		_, _ = persistImmutableRepairAudit(ctx, store, pool, key, revision, decision)
	}
	return key
}

func persistImmutableRepairAudit(ctx context.Context, store *metadata.EtcdClient, pool uint64, key string, revision int64, decision immutableDecision) (bool, error) {
	value, err := json.Marshal(decision)
	if err != nil {
		return false, err
	}
	return store.CompareAndPut(ctx, key, revision, string(value), immutableMigrationFence(pool))
}
