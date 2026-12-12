package immutable

import (
	"context"
	"crypto/sha256"
	"fmt"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

const Epoch = 1

func Replicate(ctx context.Context, targets []routing.Target, object string, payload []byte, deleting bool,
	traceparent string, attempts int, send func(context.Context, routing.Target, *datapb.ImmutableReplicaRequest) error) error {
	if err := ValidateTargets(targets); err != nil {
		return err
	}
	operation := datapb.ImmutableReplicaRequest_PUT
	var digest []byte
	if deleting {
		operation = datapb.ImmutableReplicaRequest_DELETE
	} else {
		sum := sha256.Sum256(payload)
		digest = sum[:]
	}
	results := make(chan error, len(targets))
	for _, target := range targets {
		go func(target routing.Target) {
			request := &datapb.ImmutableReplicaRequest{
				PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object), Data: payload,
				Operation: operation, Epoch: Epoch, TargetOsd: target.OSDID, Sha256: digest, Traceparent: traceparent,
			}
			results <- transport.Do(ctx, attempts, func(ctx context.Context) error { return send(ctx, target, request) })
		}(target)
	}
	var failed error
	for range targets {
		if err := <-results; err != nil && (failed == nil || transport.ShouldRetry(failed) && !transport.ShouldRetry(err)) {
			failed = err
		}
	}
	return failed
}

func ValidateTargets(targets []routing.Target) error {
	if len(targets) != 3 {
		return fmt.Errorf("immutable placement requires exactly three replicas")
	}
	seen := make(map[int32]bool, len(targets))
	for _, target := range targets {
		if !target.Immutable || target.PoolID != targets[0].PoolID || target.PGID != targets[0].PGID ||
			target.OSDID <= 0 || seen[target.OSDID] {
			return fmt.Errorf("invalid immutable placement for pool %d PG %d", targets[0].PoolID, targets[0].PGID)
		}
		seen[target.OSDID] = true
	}
	return nil
}
