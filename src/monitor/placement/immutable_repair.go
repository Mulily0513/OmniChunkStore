package placement

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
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
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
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
