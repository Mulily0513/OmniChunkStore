package omnistore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"omnistorage/sdk/go/internal/ec"
	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
	"sync"
	"time"
)

type NativeWriteAttempt struct {
	Ref   NativeChunkRef
	PGID  uint64
	Epoch uint64
	// OSDIDs records the original replica set followed by zero padding.
	OSDIDs    [3]int32
	Erasure   NativeErasureAttempt
	AttemptID [16]byte
}

type NativeErasureAttempt struct {
	Version, Data, Parity uint32
	OSDIDs                [10]int32
}

type NativeIntentClient interface {
	NativeClient
	PutChunkWithIntent(ctx context.Context, poolID uint64, data []byte, register func(context.Context, NativeWriteAttempt) error) (NativeChunkRef, error)
	ReclaimChunkAttempt(ctx context.Context, attempt NativeWriteAttempt) error
}

type NativeWriteLeaseClient interface {
	NativeIntentClient
	AcquireWriteBuffer(ctx context.Context, size uint32) (ChunkWriteLease, error)
	PutChunkLease(ctx context.Context, poolID uint64, lease ChunkWriteLease, length uint32) (NativeChunkRef, error)
	PutChunkLeaseWithIntent(ctx context.Context, poolID uint64, lease ChunkWriteLease, length uint32, register func(context.Context, NativeWriteAttempt) error) (NativeChunkRef, error)
}

// ChunkWriteLease owns one writable registered buffer until Close or submission.
// The writable slice must not escape the callback. Do not close or submit
// from the callback. A valid submission consumes the lease even on failure.
type ChunkWriteLease interface {
	Capacity() uint32
	WithWritableBytes(func([]byte) error) error
	Close()
}

func (c *nativeClient) PutChunk(ctx context.Context, poolID uint64, data []byte) (NativeChunkRef, error) {
	return c.putChunk(ctx, poolID, data, nil, nil)
}

func (c *nativeClient) PutChunkWithIntent(ctx context.Context, poolID uint64, data []byte, register func(context.Context, NativeWriteAttempt) error) (NativeChunkRef, error) {
	if register == nil {
		return NativeChunkRef{}, ErrInvalidArgument
	}
	return c.putChunk(ctx, poolID, data, nil, register)
}

func (c *nativeClient) putChunk(ctx context.Context, poolID uint64, data []byte, prepared transport.PreparedPayload, register func(context.Context, NativeWriteAttempt) error) (NativeChunkRef, error) {
	if poolID == 0 || poolID > math.MaxInt32 || len(data) > int(MaxChunkSize) {
		return NativeChunkRef{}, ErrInvalidArgument
	}
	const operation = "native_put"
	var result NativeChunkRef
	err := c.run(ctx, operation, uint64(len(data)), nil, func(ctx context.Context, retries *int) error {
		resolve := func(ctx context.Context, id uint64) ([]routing.Target, error) {
			return c.place(ctx, NativeChunkRef{PoolID: poolID, ChunkID: ChunkID(id)}, operation)
		}
		var registerAttempt func(context.Context, uint64, []routing.Target) error
		var attemptID []byte
		if register != nil {
			registerAttempt = func(ctx context.Context, id uint64, targets []routing.Target) error {
				attempt := writeAttempt(ChunkID(id), targets)
				if _, err := rand.Read(attempt.AttemptID[:]); err != nil {
					return err
				}
				attemptID = attempt.AttemptID[:]
				return register(ctx, attempt)
			}
		}
		var prepare sync.Once
		payload := prepared
		defer func() {
			if prepared == nil && payload != nil {
				payload.Close()
			}
		}()
		id, count, err := immutable.WriteOnce(ctx, poolID, data, c.base.attempts, c.ids.Next, resolve, registerAttempt,
			func(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
				commit := request.Operation == datapb.NativeChunkRequest_COMMIT
				if register != nil {
					request.AttemptId = attemptID
					switch request.Operation {
					case datapb.NativeChunkRequest_PUT:
						request.Operation = datapb.NativeChunkRequest_OWNED_PUT
					case datapb.NativeChunkRequest_PREPARE:
						request.Operation = datapb.NativeChunkRequest_OWNED_PREPARE
					case datapb.NativeChunkRequest_COMMIT:
						request.Operation = datapb.NativeChunkRequest_OWNED_COMMIT
					}
				}
				if request.Fragment != nil {
					return c.writeFragment(ctx, target, request, operation)
				}
				if commit {
					return c.call(ctx, target, request, &datapb.NativeChunkReply{}, operation, "commit")
				}
				prepare.Do(func() {
					if prepared != nil {
						return
					}
					payload = c.base.transport.PreparePayload(data)
					if payload != nil {
						c.base.metrics.observePayloadPath(payloadNativeCopy, len(data))
					}
				})
				sample, _ := c.health.Begin(target.OSDID, health.Write, uint64(len(data)), time.Now(), true)
				err := c.callWithPayload(ctx, target, request, &datapb.NativeChunkReply{}, operation, "put", payload)
				sample.Finish(time.Now(), immutable.HealthOutcome(ctx, err))
				if errors.Is(err, ErrConflict) {
					c.base.metrics.observeStageDuration(operation, "allocated_id_conflict", 0, err)
					return fmt.Errorf("allocated ChunkID %d already exists on OSD %d: %w", request.ChunkId, target.OSDID, err)
				}
				return err
			}, func(checksum func()) {
				started := time.Now()
				checksum()
				c.base.metrics.observeStageDuration(operation, "crc32c", time.Since(started), nil)
			}, func(outcome immutable.AbandonedID) {
				c.base.metrics.observeStageDuration(operation, "abandoned_id", 0, outcome.Err)
				stage := "abandoned_id_not_sent"
				if outcome.IDConflict {
					stage = "abandoned_id_conflict"
				} else if outcome.MayHaveData {
					stage = "abandoned_id_possible_data"
				}
				c.base.metrics.observeStageDuration(operation, stage, 0, outcome.Err)
				if immutable.RefreshNativeRoute(outcome.Err) {
					c.base.routing.Invalidate(outcome.PoolID)
				}
			}, c.base.metrics.codingObserver(operation, "ec_encode"))
		*retries = count
		if err == nil {
			result = NativeChunkRef{PoolID: poolID, ChunkID: ChunkID(id)}
		}
		return err
	})
	return result, err
}

func (c *nativeClient) writeFragment(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest, operation string) error {
	wire := "commit"
	var payload transport.PreparedPayload
	if request.Operation == datapb.NativeChunkRequest_PREPARE || request.Operation == datapb.NativeChunkRequest_OWNED_PREPARE {
		wire = "put"
		payload = c.base.transport.PreparePayload(request.Data)
		if payload != nil {
			defer payload.Close()
			c.base.metrics.observePayloadPath(payloadNativeCopy, len(request.Data))
		}
	}
	sample, _ := c.health.Begin(target.OSDID, health.Write, uint64(len(request.Data)), time.Now(), true)
	err := c.callWithPayload(ctx, target, request, &datapb.NativeChunkReply{}, operation, wire, payload)
	sample.Finish(time.Now(), immutable.HealthOutcome(ctx, err))
	return err
}

func writeAttempt(id ChunkID, targets []routing.Target) NativeWriteAttempt {
	attempt := NativeWriteAttempt{
		Ref:  NativeChunkRef{PoolID: targets[0].PoolID, ChunkID: id},
		PGID: targets[0].PGID, Epoch: immutable.Epoch,
	}
	if scheme := targets[0].Erasure; scheme.Supported() {
		attempt.Erasure.Version = ec.LayoutVersion
		attempt.Erasure.Data, attempt.Erasure.Parity = uint32(scheme.Data), uint32(scheme.Parity)
		for slot, target := range targets {
			attempt.Erasure.OSDIDs[slot] = target.OSDID
		}
		return attempt
	}
	for idx, target := range targets {
		attempt.OSDIDs[idx] = target.OSDID
	}
	return attempt
}

func (attempt NativeWriteAttempt) checkPlacement(targets []routing.Target) error {
	if err := immutable.ValidateTargets(targets); err != nil {
		return err
	}
	if attempt.Ref.PoolID != targets[0].PoolID || attempt.PGID != targets[0].PGID || attempt.Epoch != immutable.Epoch {
		return fmt.Errorf("write attempt %d placement has changed: %w", attempt.Ref.ChunkID, ErrConflict)
	}
	if targets[0].Erasure.Supported() {
		if expected := writeAttempt(attempt.Ref.ChunkID, targets); attempt.Erasure != expected.Erasure || attempt.OSDIDs != expected.OSDIDs {
			return fmt.Errorf("write attempt %d EC slots have changed: %w", attempt.Ref.ChunkID, ErrConflict)
		}
		return nil
	}
	if attempt.Erasure != (NativeErasureAttempt{}) {
		return fmt.Errorf("write attempt %d no longer has EC placement: %w", attempt.Ref.ChunkID, ErrConflict)
	}
	for _, unused := range attempt.OSDIDs[len(targets):] {
		if unused != 0 {
			return fmt.Errorf("write attempt %d replica count has changed: %w", attempt.Ref.ChunkID, ErrConflict)
		}
	}
	for _, target := range targets {
		present := false
		for _, original := range attempt.OSDIDs[:len(targets)] {
			present = present || original == target.OSDID
		}
		if !present {
			return fmt.Errorf("write attempt %d replica set has changed: %w", attempt.Ref.ChunkID, ErrConflict)
		}
	}
	return nil
}

func (c *nativeClient) DeleteChunk(ctx context.Context, ref NativeChunkRef) error {
	return c.deleteChunk(ctx, ref, nil)
}

func (c *nativeClient) ReclaimChunkAttempt(ctx context.Context, attempt NativeWriteAttempt) error {
	if attempt.Epoch != immutable.Epoch || attempt.AttemptID == ([16]byte{}) {
		return ErrInvalidArgument
	}
	return c.deleteChunk(ctx, attempt.Ref, &attempt)
}

func (c *nativeClient) deleteChunk(ctx context.Context, ref NativeChunkRef, attempt *NativeWriteAttempt) error {
	if !validNativeRef(ref) {
		return ErrInvalidArgument
	}
	operation, op := "native_delete", datapb.NativeChunkRequest_DELETE
	if attempt != nil {
		operation, op = "native_reclaim", datapb.NativeChunkRequest_RECLAIM
	}
	return c.run(ctx, operation, 0, nil, func(ctx context.Context, retries *int) error {
		made := 0
		err := transport.DoWithPolicy(ctx, c.base.attempts, immutable.RetryNative, func(ctx context.Context) error {
			made++
			targets, err := c.place(ctx, ref, operation)
			if err == nil && attempt != nil {
				err = attempt.checkPlacement(targets)
			}
			if err == nil {
				err = immutable.ReplicateNative(ctx, targets, func(ctx context.Context, target routing.Target) error {
					request := immutable.NativeRequest(target, uint64(ref.ChunkID), op)
					if attempt != nil {
						request.AttemptId = attempt.AttemptID[:]
					}
					return c.call(ctx, target, request, &datapb.NativeChunkReply{}, operation, "delete")
				})
			}
			if immutable.RefreshNativeRoute(err) {
				c.base.routing.Invalidate(ref.PoolID)
			}
			return err
		})
		if made > 0 {
			*retries = made - 1
		}
		return err
	})
}
