package immutable

import (
	"context"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
)

func writeQuorum(ctx context.Context, targets []routing.Target, id uint64, payload, crc []byte,
	send NativeCall, abandoned *AbandonedID) error {
	type result struct {
		target routing.Target
		err    error
	}
	prepareCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan result, len(targets))
	for _, target := range targets {
		go func(target routing.Target) {
			request := NativeRequest(target, id, datapb.NativeChunkRequest_PREPARE)
			request.Data, request.Crc32CLe = payload, crc
			done <- result{target, send(prepareCtx, target, request)}
		}(target)
	}

	var prepared [2]routing.Target
	count := 0
	var failed error
	for range targets {
		reply := <-done
		failed = replicaOutcome(failed, reply.err, abandoned)
		if reply.err == nil && count < len(prepared) {
			prepared[count] = reply.target
			count++
			if count == len(prepared) {
				cancel()
			}
		}
	}
	if count != len(prepared) || abandoned.IDConflict {
		return failed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	evidence := []int32{prepared[0].OSDID, prepared[1].OSDID}
	for _, target := range prepared {
		go func(target routing.Target) {
			request := NativeRequest(target, id, datapb.NativeChunkRequest_COMMIT)
			request.Length = uint64(len(payload))
			request.Crc32CLe, request.PreparedOsds = crc, evidence
			done <- result{target, send(ctx, target, request)}
		}(target)
	}
	failed = nil
	for range prepared {
		failed = replicaOutcome(failed, (<-done).err, abandoned)
	}
	return failed
}
