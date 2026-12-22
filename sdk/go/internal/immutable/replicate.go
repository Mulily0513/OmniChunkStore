package immutable

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

const Epoch = 1

func Send(ctx context.Context, data *transport.DataRPC, target routing.Target, request *datapb.ImmutableReplicaRequest) (int32, error) {
	response := &datapb.WriteReply{}
	err := data.CallProto(ctx, target.Endpoints, "osd.internal_rpc_service_osd", "process_immutable_replica", request, response)
	return response.GetState(), err
}

func Replicate(ctx context.Context, targets []routing.Target, object string, payload []byte, deleting bool,
	attempts int, send func(context.Context, routing.Target, *datapb.ImmutableReplicaRequest) error) (int, error) {
	if err := ValidateTargets(targets); err != nil {
		return 0, err
	}
	operation := datapb.ImmutableReplicaRequest_PUT
	var digest, crc []byte
	var format uint32
	if deleting {
		operation = datapb.ImmutableReplicaRequest_DELETE
	} else {
		if len(payload) > maxChunkSize {
			return 0, fmt.Errorf("immutable payload exceeds %d bytes", maxChunkSize)
		}
		sum := sha256.Sum256(payload)
		digest = sum[:]
		crc = checksums(payload)
		format = checksumFormat
	}
	type result struct {
		retries int
		err     error
	}
	results := make(chan result, len(targets))
	for _, target := range targets {
		go func(target routing.Target) {
			request := &datapb.ImmutableReplicaRequest{
				PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object), Data: payload,
				Operation: operation, Epoch: Epoch, TargetOsd: target.OSDID, Sha256: digest,
				ChecksumFormat: format, Crc32CLe: crc,
			}
			made := 0
			err := transport.Do(ctx, attempts, func(ctx context.Context) error {
				made++
				return send(ctx, target, request)
			})
			retries := 0
			if made > 1 {
				retries = made - 1
			}
			results <- result{retries, err}
		}(target)
	}
	var failed error
	var retries int
	for range targets {
		outcome := <-results
		retries += outcome.retries
		if err := outcome.err; err != nil && (failed == nil || transport.ShouldRetry(failed) && !transport.ShouldRetry(err)) {
			failed = err
		}
	}
	return retries, failed
}

func FirstReply(ctx context.Context, targets []routing.Target, call func(context.Context, routing.Target) error) (int, error) {
	if err := ValidateTargets(targets); err != nil {
		return 0, err
	}
	var failure error
	var retries int
	for index, target := range targets {
		if err := ctx.Err(); err != nil {
			return retries, err
		}
		retries = index
		err := call(ctx, target)
		if err == nil {
			return retries, nil
		}
		var wire *status.StatusError
		if failure == nil || (errors.As(failure, &wire) && wire.Status == status.StatusNotFound) || errors.Is(err, status.ErrCorrupt) {
			failure = err
		}
	}
	if err := ctx.Err(); err != nil {
		return retries, err
	}
	return retries, failure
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
