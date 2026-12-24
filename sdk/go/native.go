package omnistore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
)

type ChunkID uint64

type NativeChunkRef struct {
	PoolID  uint64
	ChunkID ChunkID
}

// NativeClient operates on allocator-owned Write Once chunks, not legacy string keys.
type NativeClient interface {
	// PutChunk borrows data until it returns, and returns a reference only after three durable ACKs.
	PutChunk(ctx context.Context, poolID uint64, data []byte) (NativeChunkRef, error)
	ReadAt(ctx context.Context, ref NativeChunkRef, offset uint32, dst []byte) (int, error)
	StatChunk(ctx context.Context, ref NativeChunkRef) (ChunkInfo, error)
	DeleteChunk(ctx context.Context, ref NativeChunkRef) error
	Close() error
}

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

type NativeWriteAttempt struct {
	Ref    NativeChunkRef
	PGID   uint64
	Epoch  uint64
	OSDIDs [3]int32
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

type nativeClient struct {
	base          *client
	ids           *immutable.ChunkIDAllocator
	mu            sync.Mutex
	closed        bool
	requests      map[*context.CancelFunc]struct{}
	active        sync.WaitGroup
	close         sync.Once
	closeErr      error
	readLeases    int32
	maxReadLeases int32
}

func NewNative(cfg Config) (NativeClient, error) {
	base, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &nativeClient{base: base, requests: make(map[*context.CancelFunc]struct{}), maxReadLeases: int32(nativePayloadSlots(cfg) - 1),
		ids: immutable.NewChunkIDAllocator(timeout, func(ctx context.Context) (ids immutable.IDRange, err error) {
			err = base.observeStage(ctx, "native_put", "id_range_fetch", func(ctx context.Context) error {
				ids.Start, ids.End, err = base.routing.AllocateChunkIDRange(ctx)
				return err
			})
			switch grpcstatus.Code(err) {
			case codes.Unimplemented:
				err = fmt.Errorf("%w: %v", ErrUnsupported, err)
			case codes.FailedPrecondition, codes.ResourceExhausted:
				err = fmt.Errorf("%w: chunk ID allocation: %v", ErrUnavailable, err)
			}
			return ids, err
		}),
	}, nil
}

func (c *nativeClient) Close() error {
	c.close.Do(func() {
		c.mu.Lock()
		c.closed = true
		for cancel := range c.requests {
			(*cancel)()
		}
		c.mu.Unlock()
		c.ids.Close()
		c.active.Wait()
		c.closeErr = c.base.Close()
	})
	return c.closeErr
}

func (c *nativeClient) run(ctx context.Context, operation string, size uint64, responseBytes *uint64,
	run func(context.Context, *int) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrUnavailable
	}
	c.requests[&cancel] = struct{}{}
	c.active.Add(1)
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.requests, &cancel)
		c.mu.Unlock()
		c.active.Done()
	}()
	return c.base.observeRequest(ctx, operation, size, responseBytes, run)
}

func (c *nativeClient) place(ctx context.Context, ref NativeChunkRef, operation string) ([]routing.Target, error) {
	var targets []routing.Target
	err := c.base.observeStage(ctx, operation, "placement", func(ctx context.Context) error {
		placement, err := c.base.routing.PlaceChunk(ctx, ref.PoolID, uint64(ref.ChunkID))
		if err != nil {
			var monitor *routing.MonitorError
			if errors.As(err, &monitor) {
				return &status.StatusError{Status: monitor.Status}
			}
			return err
		}
		if !placement.Immutable() {
			return ErrUnsupported
		}
		targets = placement.Replicas()
		return nil
	})
	return targets, err
}

type nativeReply interface {
	proto.Message
	GetState() int32
}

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

func (c *nativeClient) call(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest,
	reply nativeReply, operation, wireOperation string) error {
	return c.callWithPayload(ctx, target, request, reply, operation, wireOperation, nil)
}

func (c *nativeClient) callWithPayload(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest,
	reply nativeReply, operation, wireOperation string, payload transport.PreparedPayload) error {
	return c.base.observeStage(ctx, operation, "data_rpc", func(ctx context.Context) error {
		request.Traceparent = traceparent(ctx)
		var fallback func() proto.Message
		if payload != nil {
			original := request
			metadata := *request
			metadata.Data = nil
			request = &metadata
			fallback = func() proto.Message { return original }
		}
		if err := c.base.transport.CallWithPayload(ctx, target.Endpoints, dataRPCService, "process_native_chunk", request, reply, payload, fallback); err != nil {
			return err
		}
		return dataStateError(wireOperation, reply.GetState())
	})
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
		if register != nil {
			registerAttempt = func(ctx context.Context, id uint64, targets []routing.Target) error {
				return register(ctx, writeAttempt(ChunkID(id), targets))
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
				prepare.Do(func() {
					if prepared != nil {
						return
					}
					payload = c.base.transport.PreparePayload(data)
					if payload != nil {
						c.base.metrics.observePayloadPath(payloadNativeCopy, len(data))
					}
				})
				err := c.callWithPayload(ctx, target, request, &datapb.NativeChunkReply{}, operation, "put", payload)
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
			})
		*retries = count
		if err == nil {
			result = NativeChunkRef{PoolID: poolID, ChunkID: ChunkID(id)}
		}
		return err
	})
	return result, err
}

func validNativeRef(ref NativeChunkRef) bool {
	return ref.PoolID > 0 && ref.PoolID <= math.MaxInt32 && ref.ChunkID != 0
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
		*retries, err = immutable.FirstReply(ctx, targets, func(ctx context.Context, target routing.Target) error {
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
		*retries, err = immutable.FirstReply(ctx, targets, func(ctx context.Context, target routing.Target) error {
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

func writeAttempt(id ChunkID, targets []routing.Target) NativeWriteAttempt {
	attempt := NativeWriteAttempt{
		Ref:  NativeChunkRef{PoolID: targets[0].PoolID, ChunkID: id},
		PGID: targets[0].PGID, Epoch: immutable.Epoch,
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
	for _, target := range targets {
		if target.OSDID != attempt.OSDIDs[0] && target.OSDID != attempt.OSDIDs[1] && target.OSDID != attempt.OSDIDs[2] {
			return fmt.Errorf("write attempt %d replica set has changed: %w", attempt.Ref.ChunkID, ErrConflict)
		}
	}
	return nil
}

func (c *nativeClient) DeleteChunk(ctx context.Context, ref NativeChunkRef) error {
	return c.deleteChunk(ctx, ref, nil)
}

func (c *nativeClient) ReclaimChunkAttempt(ctx context.Context, attempt NativeWriteAttempt) error {
	if attempt.Epoch != immutable.Epoch {
		return ErrInvalidArgument
	}
	return c.deleteChunk(ctx, attempt.Ref, attempt.checkPlacement)
}

func (c *nativeClient) deleteChunk(ctx context.Context, ref NativeChunkRef, check func([]routing.Target) error) error {
	if !validNativeRef(ref) {
		return ErrInvalidArgument
	}
	const operation = "native_delete"
	return c.run(ctx, operation, 0, nil, func(ctx context.Context, retries *int) error {
		made := 0
		err := transport.DoWithPolicy(ctx, c.base.attempts, immutable.RetryNative, func(ctx context.Context) error {
			made++
			targets, err := c.place(ctx, ref, operation)
			if err == nil && check != nil {
				err = check(targets)
			}
			if err == nil {
				err = immutable.ReplicateNative(ctx, targets, func(ctx context.Context, target routing.Target) error {
					request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_DELETE)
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
