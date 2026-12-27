package omnistore

import (
	"context"
	"io"
	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
	"sync/atomic"
	"time"
)

type nativeReadReplyInto struct {
	datapb.NativeChunkReply
	destination     []byte
	payload         transport.PayloadLease
	limit           int
	sharedSlot      bool
	drainCompletion bool
	slotUnavailable bool
	replyTransport  transport.Transport
}

func (r *nativeReadReplyInto) SetReplyTransport(kind transport.Transport) { r.replyTransport = kind }

func (r *nativeReadReplyInto) SharedPayloadSlot() bool { return r.sharedSlot }

func (r *nativeReadReplyInto) DrainCanceledCompletion() bool { return r.drainCompletion }

func (r *nativeReadReplyInto) MarkPayloadSlotUnavailable() { r.slotUnavailable = true }

func (r *nativeReadReplyInto) Close() {
	if r.payload != nil {
		r.payload.Close()
	}
}

func (r *nativeReadReplyInto) Reset() {
	r.NativeChunkReply.Reset()
	r.Data = r.destination[:0]
}

func (r *nativeReadReplyInto) AcceptPayload(payload transport.PayloadLease) error {
	if len(payload.Bytes()) > r.limit || len(r.Data) != 0 {
		return ErrCorrupt
	}
	r.payload = payload
	return nil
}

func (c *nativeClient) ReadAt(ctx context.Context, ref NativeChunkRef, offset uint32, dst []byte) (int, error) {
	if !validNativeRef(ref) {
		return 0, ErrInvalidArgument
	}
	if uint64(offset)+uint64(len(dst)) > uint64(MaxChunkSize) {
		return 0, ErrOutOfRange
	}
	_, size, err := c.readChunk(ctx, ref, offset, uint32(len(dst)), dst[:len(dst):len(dst)], false)
	return size, err
}

func (c *nativeClient) ReadLease(ctx context.Context, ref NativeChunkRef, offset, length uint32) (ChunkReadLease, error) {
	lease, err := c.readLease(ctx, ref, offset, length, false)
	if lease == nil {
		return nil, err
	}
	return lease, err
}

func (c *nativeClient) SharedReadLeaseSlots() int {
	capacity := int(c.base.transport.PayloadPoolCapacity())
	if capacity <= 2 {
		return 0
	}
	return capacity - 2
}

func (c *nativeClient) ReadPageLease(ctx context.Context, ref NativeChunkRef, offset, length uint32) (PageReadLease, error) {
	lease, err := c.readLease(ctx, ref, offset, length, true)
	if lease == nil {
		return nil, err
	}
	return lease, err
}

func (c *nativeClient) readLease(ctx context.Context, ref NativeChunkRef, offset, length uint32, shared bool) (*chunkReadLease, error) {
	if !validNativeRef(ref) {
		return nil, ErrInvalidArgument
	}
	if uint64(offset)+uint64(length) > uint64(MaxChunkSize) {
		return nil, ErrOutOfRange
	}
	if length == 0 {
		return &chunkReadLease{}, nil
	}
	for {
		active := atomic.LoadInt32(&c.readLeases)
		if active >= c.maxReadLeases {
			return nil, ErrUnavailable
		}
		if atomic.CompareAndSwapInt32(&c.readLeases, active, active+1) {
			break
		}
	}
	lease, _, err := c.readChunk(ctx, ref, offset, length, nil, shared)
	if lease == nil {
		atomic.AddInt32(&c.readLeases, -1)
		return nil, err
	}
	lease.release = func() { atomic.AddInt32(&c.readLeases, -1) }
	return lease, err
}

func (c *nativeClient) readWithPlacement(ctx context.Context, ref NativeChunkRef, operation string, retries *int,
	read func(context.Context, []routing.Target, *int) error) error {
	attempts := 0
	return transport.DoWithPolicy(ctx, c.base.attempts, immutable.RetryNative, func(ctx context.Context) error {
		if attempts != 0 {
			*retries += 1
		}
		attempts++
		targets, err := c.place(ctx, ref, operation)
		if err == nil {
			var failovers int
			err = read(ctx, targets, &failovers)
			*retries += failovers
		}
		if immutable.RefreshNativeRoute(err) {
			c.base.routing.Invalidate(ref.PoolID)
		}
		return err
	})
}

func (c *nativeClient) readChunk(ctx context.Context, ref NativeChunkRef, offset, length uint32, dst []byte, shared bool) (*chunkReadLease, int, error) {
	if length == 0 {
		return nil, 0, nil
	}
	const operation = "native_read"
	var size uint64
	var lease *chunkReadLease
	hedgeUsed := false
	read := func(ctx context.Context, targets []routing.Target, retries *int) error {
		if len(targets) != 0 && targets[0].Erasure.Supported() {
			data, err := immutable.ReadErasure(ctx, targets[0].Erasure, targets, uint64(ref.ChunkID), uint64(offset), int(length),
				c.callFragment(operation), c.base.metrics.codingObserver(operation, "ec_decode"))
			if err != nil {
				return err
			}
			size = uint64(len(data))
			if dst == nil {
				lease = &chunkReadLease{data: data}
			} else {
				copy(dst, data)
			}
			return nil
		}
		call := func(ctx context.Context, target routing.Target, reply *nativeReadReplyInto) error {
			request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
			request.Offset, request.Length = uint64(offset), uint64(length)
			if err := c.call(ctx, target, request, reply, operation, "read"); err != nil {
				reply.Close()
				return err
			}
			if len(reply.Data) > int(length) {
				reply.Close()
				return ErrCorrupt
			}
			return nil
		}
		consume := func(reply *nativeReadReplyInto) {
			data := reply.Data
			if reply.payload != nil {
				data = reply.payload.Bytes()
			}
			size = uint64(len(data))
			if dst == nil {
				lease = &chunkReadLease{payload: reply.payload, data: reply.Data, slotUnavailable: reply.slotUnavailable, replyTransport: reply.replyTransport}
				if reply.payload != nil {
					c.base.metrics.observePayloadPath(payloadReadLease, len(data))
				}
			} else if reply.payload != nil {
				copy(dst, data)
				c.base.metrics.observePayloadPath(payloadReadInto, len(data))
				reply.Close()
			} else if len(data) != 0 && &data[0] != &dst[0] {
				copy(dst, data)
			}
		}
		if !hedgeUsed && c.hedges.Admit() {
			hedgeUsed = true
			reply, failovers, err := immutable.HedgedReply(ctx, &c.readPolicy, targets, &c.health, uint64(length), &c.hedges,
				func(ctx context.Context, target routing.Target) (immutable.ReadResult, error) {
					reply := &nativeReadReplyInto{limit: int(length), sharedSlot: shared, drainCompletion: true}
					return reply, call(ctx, target, reply)
				})
			*retries = failovers
			if err == nil {
				consume(reply.(*nativeReadReplyInto))
			}
			return err
		}
		failovers, err := c.readPolicy.FirstReply(ctx, targets, &c.health, uint64(length), func(ctx context.Context, target routing.Target) error {
			reply := nativeReadReplyInto{destination: dst[:len(dst):len(dst)], limit: int(length), sharedSlot: shared}
			if err := call(ctx, target, &reply); err != nil {
				return err
			}
			consume(&reply)
			return nil
		})
		*retries = failovers
		return err
	}
	err := c.run(ctx, operation, uint64(length), &size, func(ctx context.Context, retries *int) error {
		return c.readWithPlacement(ctx, ref, operation, retries, read)
	})
	if err == nil && size < uint64(length) {
		err = io.EOF
	}
	return lease, int(size), err
}

func (c *nativeClient) StatChunk(ctx context.Context, ref NativeChunkRef) (ChunkInfo, error) {
	var result ChunkInfo
	if !validNativeRef(ref) {
		return result, ErrInvalidArgument
	}
	const operation = "native_stat"
	read := func(ctx context.Context, targets []routing.Target, retries *int) error {
		if len(targets) != 0 && targets[0].Erasure.Supported() {
			size, err := immutable.StatErasure(ctx, targets[0].Erasure, targets, uint64(ref.ChunkID), c.callFragment(operation))
			if err == nil {
				result.Size = size
			}
			return err
		}
		failovers, err := c.readPolicy.FirstReply(ctx, targets, &c.health, 0, func(ctx context.Context, target routing.Target) error {
			request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_STAT)
			var reply datapb.NativeChunkReply
			if err := c.call(ctx, target, request, &reply, operation, "stat"); err != nil {
				return err
			}
			if reply.Size_ > MaxChunkSize {
				return ErrCorrupt
			}
			result.Size = reply.Size_
			return nil
		})
		*retries = failovers
		return err
	}
	err := c.run(ctx, operation, 0, nil, func(ctx context.Context, retries *int) error {
		return c.readWithPlacement(ctx, ref, operation, retries, read)
	})
	return result, err
}

func (c *nativeClient) callFragment(operation string) immutable.FragmentCall {
	return func(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest) (*datapb.NativeChunkReply, error) {
		wire := "read"
		if request.Operation == datapb.NativeChunkRequest_STAT {
			wire = "stat"
		}
		var reply datapb.NativeChunkReply
		sample := c.health.BeginRequired(target.OSDID, health.Read, request.Length, time.Now())
		err := c.call(ctx, target, request, &reply, operation, wire)
		sample.Finish(time.Now(), immutable.HealthOutcome(ctx, err))
		return &reply, err
	}
}
