package omnistore

import (
	"context"
	"io"
	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
	"sync/atomic"
)

type nativeReadReplyInto struct {
	datapb.NativeChunkReply
	destination     []byte
	payload         transport.PayloadLease
	limit           int
	sharedSlot      bool
	slotUnavailable bool
	replyTransport  transport.Transport
}

func (r *nativeReadReplyInto) SetReplyTransport(kind transport.Transport) { r.replyTransport = kind }

func (r *nativeReadReplyInto) SharedPayloadSlot() bool { return r.sharedSlot }

func (r *nativeReadReplyInto) MarkPayloadSlotUnavailable() { r.slotUnavailable = true }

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

func (c *nativeClient) readChunk(ctx context.Context, ref NativeChunkRef, offset, length uint32, dst []byte, shared bool) (*chunkReadLease, int, error) {
	if length == 0 {
		return nil, 0, nil
	}
	const operation = "native_read"
	var size uint64
	var lease *chunkReadLease
	err := c.run(ctx, operation, uint64(length), &size, func(ctx context.Context, retries *int) error {
		targets, err := c.place(ctx, ref, operation)
		if err != nil {
			return err
		}
		*retries, err = c.readPolicy.FirstReply(ctx, targets, &c.health, uint64(length), func(ctx context.Context, target routing.Target) error {
			request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
			request.Offset, request.Length = uint64(offset), uint64(length)
			reply := nativeReadReplyInto{destination: dst[:len(dst):len(dst)], limit: int(length), sharedSlot: shared}
			if err := c.call(ctx, target, request, &reply, operation, "read"); err != nil {
				if reply.payload != nil {
					reply.payload.Close()
				}
				return err
			}
			if len(reply.Data) > int(length) {
				return ErrCorrupt
			}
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
				reply.payload.Close()
			} else if len(data) != 0 && &data[0] != &dst[0] {
				copy(dst, data)
			}
			return nil
		})
		return err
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
	err := c.run(ctx, operation, 0, nil, func(ctx context.Context, retries *int) error {
		targets, err := c.place(ctx, ref, operation)
		if err != nil {
			return err
		}
		*retries, err = c.readPolicy.FirstReply(ctx, targets, &c.health, 0, func(ctx context.Context, target routing.Target) error {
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
		return err
	})
	return result, err
}
