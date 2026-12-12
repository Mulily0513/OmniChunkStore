package immutable

import (
	"context"
	"crypto/sha256"
	"errors"
	"syscall"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

var ErrAbsent = errors.New("immutable object is not visible")

func BackupRead(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC,
	pool, epoch uint64, object string, offset, length uint32, original error) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	leader, err := routes.Resolve(ctx, pool, object)
	if err != nil || !leader.Immutable {
		return nil, original
	}
	targets, err := routes.ResolveImmutableReplicas(ctx, pool, object)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || len(targets) == 0 {
		return nil, original
	}
	return backupDecisionRead(ctx, routes, dataRPC, leader, targets, epoch, object, offset, length, original)
}

func backupDecisionRead(ctx context.Context, routes *routing.Client, dataRPC *transport.DataRPC,
	leader routing.Target, targets []routing.Target, epoch uint64, object string, offset, length uint32,
	original error) ([]byte, error) {
	const maxPayload = 4 << 20
	for _, target := range targets {
		if target.OSDID == leader.OSDID || target.PGID != leader.PGID || !dataRPC.Supports(target.Endpoints) {
			continue
		}
		request := &datapb.ReadRequest{PoolId: leader.PoolID, PgId: leader.PGID,
			ObjectName: []byte(object), Length: maxPayload, ImmutableBackupEpoch: epoch}
		reply := &datapb.ReadReply{}
		attempt, cancel := context.WithTimeout(ctx, time.Second)
		err := dataRPC.CallProto(attempt, target.Endpoints, "osd.rpc_service_osd", "process_read", request, reply)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		payload := reply.GetData()
		if err != nil || reply.GetState() != 0 || len(payload) > maxPayload {
			continue
		}
		digest := sha256.Sum256(payload)
		validation := &datapb.ImmutableReplicaRequest{PoolId: leader.PoolID, PgId: leader.PGID,
			ObjectName: []byte(object), Epoch: epoch, Primary: targets[0].OSDID,
			Phase: datapb.ImmutableReplicaRequest_DECISION_VALIDATE_READ, Sha256: digest[:], ExpectedSize: uint32(len(payload))}
		err = transport.Do(ctx, 3, func(ctx context.Context) error {
			current, err := routes.Resolve(ctx, leader.PoolID, object)
			if err != nil {
				return err
			}
			if current.PGID != leader.PGID || !current.Immutable {
				return original
			}
			err = callReplicaOnce(ctx, dataRPC, current, validation)
			if transport.ShouldRetry(err) {
				routes.Invalidate(leader.PoolID)
			}
			return err
		})
		switch {
		case err == nil:
			start := uint64(offset)
			if start >= uint64(len(payload)) {
				return payload[len(payload):], nil
			}
			end := start + uint64(length)
			if end > uint64(len(payload)) {
				end = uint64(len(payload))
			}
			return payload[start:end], nil
		case errors.Is(err, syscall.ENOENT), errors.Is(err, syscall.ESTALE):
			return nil, ErrAbsent
		case !errors.Is(err, syscall.EEXIST):
			return nil, err
		}
	}
	return nil, original
}
