package omnistore

import (
	"context"
	"errors"
	"math"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
	"sync"
)

type NativeLeaseClient interface {
	NativeClient
	ReadLease(ctx context.Context, ref NativeChunkRef, offset, length uint32) (ChunkReadLease, error)
}

type ChunkReadLease interface {
	WithBytes(func([]byte) error) error
	Close()
}

// TransferableReadLease allows another owner to adopt a read-only buffer.
// TakeBytes consumes the lease; the new owner must call release after all
// readers stop using the bytes. Close on the original lease becomes a no-op.
type TransferableReadLease interface {
	ChunkReadLease
	TakeBytes() (data []byte, release func(), err error)
}

type PageReadLease interface {
	TransferableReadLease
	NativeBacked() bool
	NativeSlotUnavailable() bool
}

func PageReadReplyTransport(lease PageReadLease) string {
	if reply, ok := lease.(interface{ ReplyTransport() string }); ok {
		return reply.ReplyTransport()
	}
	return ""
}

type NativePageLeaseClient interface {
	NativeClient
	SharedReadLeaseSlots() int
	ReadPageLease(ctx context.Context, ref NativeChunkRef, offset, length uint32) (PageReadLease, error)
}

func nativePayloadSlots(cfg Config) int {
	if cfg.NativePayloadSlots == 0 {
		return 8
	}
	return cfg.NativePayloadSlots
}

type chunkReadLease struct {
	mu              sync.RWMutex
	payload         transport.PayloadLease
	data            []byte
	closed          bool
	release         func()
	slotUnavailable bool
	replyTransport  transport.Transport
}

func (l *chunkReadLease) NativeSlotUnavailable() bool { return l.slotUnavailable }

func (l *chunkReadLease) ReplyTransport() string { return string(l.replyTransport) }

func (l *chunkReadLease) NativeBacked() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.payload != nil
}

func (l *chunkReadLease) WithBytes(use func([]byte) error) error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed || use == nil {
		return ErrInvalidArgument
	}
	if l.payload != nil {
		return use(l.payload.Bytes())
	}
	return use(l.data)
}

func (l *chunkReadLease) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.payload != nil {
		l.payload.Close()
		l.payload = nil
	}
	l.data = nil
	l.closed = true
	if l.release != nil {
		l.release()
		l.release = nil
	}
}

func (l *chunkReadLease) TakeBytes() ([]byte, func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, nil, ErrInvalidArgument
	}
	data, payload, release := l.data, l.payload, l.release
	if payload != nil {
		data = payload.Bytes()
	}
	l.data, l.payload, l.release, l.closed = nil, nil, nil, true
	var once sync.Once
	return data[:len(data):len(data)], func() {
		once.Do(func() {
			if payload != nil {
				payload.Close()
			}
			if release != nil {
				release()
			}
		})
	}, nil
}

type chunkWriteLease struct {
	owner   *nativeClient
	size    uint32
	mu      sync.Mutex
	payload transport.WritablePayload
}

func (lease *chunkWriteLease) Capacity() uint32 { return lease.size }

func (lease *chunkWriteLease) WithWritableBytes(fill func([]byte) error) error {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	if lease.payload == nil || fill == nil {
		return ErrInvalidArgument
	}
	return fill(lease.payload.Bytes())
}

func (lease *chunkWriteLease) Close() {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	if lease.payload != nil {
		lease.payload.Close()
		lease.payload = nil
	}
}

type NativeWriteBuilderClient interface {
	NativeWriteLeaseClient
	AcquireWriteBuilder(ctx context.Context, size uint32) (ChunkWriteLease, error)
}

func (c *nativeClient) AcquireWriteBuffer(ctx context.Context, size uint32) (ChunkWriteLease, error) {
	return c.acquireWriteBuffer(ctx, size, false)
}

func (c *nativeClient) AcquireWriteBuilder(ctx context.Context, size uint32) (ChunkWriteLease, error) {
	return c.acquireWriteBuffer(ctx, size, true)
}

func (c *nativeClient) acquireWriteBuffer(ctx context.Context, size uint32, shared bool) (ChunkWriteLease, error) {
	if size == 0 || size > MaxChunkSize {
		return nil, ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	payload, err := c.base.transport.AcquirePayload(size, shared)
	if errors.Is(err, transport.ErrNoEndpoint) {
		return nil, ErrUnsupported
	}
	if errors.Is(err, datardma.ErrUnavailable) {
		return nil, ErrUnavailable
	}
	if err != nil {
		return nil, err
	}
	data := payload.Bytes()
	for index := range data {
		data[index] = 0
	}
	return &chunkWriteLease{owner: c, size: size, payload: payload}, nil
}

func (c *nativeClient) PutChunkLease(ctx context.Context, poolID uint64, lease ChunkWriteLease, length uint32) (NativeChunkRef, error) {
	return c.putChunkLease(ctx, poolID, lease, length, nil)
}

func (c *nativeClient) PutChunkLeaseWithIntent(ctx context.Context, poolID uint64, lease ChunkWriteLease, length uint32, register func(context.Context, NativeWriteAttempt) error) (NativeChunkRef, error) {
	if register == nil {
		return NativeChunkRef{}, ErrInvalidArgument
	}
	return c.putChunkLease(ctx, poolID, lease, length, register)
}

func (c *nativeClient) putChunkLease(ctx context.Context, poolID uint64, input ChunkWriteLease, length uint32, register func(context.Context, NativeWriteAttempt) error) (NativeChunkRef, error) {
	lease, ok := input.(*chunkWriteLease)
	if !ok || lease == nil || lease.owner != c || length == 0 || length > lease.size || poolID == 0 || poolID > math.MaxInt32 {
		return NativeChunkRef{}, ErrInvalidArgument
	}
	lease.mu.Lock()
	payload := lease.payload
	if payload == nil || !payload.Seal(length) {
		lease.mu.Unlock()
		return NativeChunkRef{}, ErrInvalidArgument
	}
	lease.payload = nil
	lease.mu.Unlock()
	defer payload.Close()
	ref, err := c.putChunk(ctx, poolID, payload.Bytes(), payload, register)
	if err == nil {
		c.base.metrics.observePayloadPath(payloadWriteLease, int(length))
	}
	return ref, err
}
