package omnistore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/gogo/protobuf/proto"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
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

type nativeClient struct {
	base     *client
	ids      *immutable.ChunkIDAllocator
	mu       sync.Mutex
	closed   bool
	requests map[*context.CancelFunc]struct{}
	active   sync.WaitGroup
	close    sync.Once
	closeErr error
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
	return &nativeClient{base: base, requests: make(map[*context.CancelFunc]struct{}),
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
	destination []byte
}

func (r *nativeReadReplyInto) Reset() {
	r.NativeChunkReply.Reset()
	r.Data = r.destination[:0]
}

func (c *nativeClient) call(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest,
	reply nativeReply, operation, wireOperation string) error {
	return c.base.observeStage(ctx, operation, "data_rpc", func(ctx context.Context) error {
		request.Traceparent = traceparent(ctx)
		if err := c.base.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_native_chunk", request, reply); err != nil {
			return err
		}
		return dataStateError(wireOperation, reply.GetState())
	})
}

func (c *nativeClient) PutChunk(ctx context.Context, poolID uint64, data []byte) (NativeChunkRef, error) {
	if poolID == 0 || poolID > math.MaxInt32 || len(data) > int(MaxChunkSize) {
		return NativeChunkRef{}, ErrInvalidArgument
	}
	const operation = "native_put"
	var result NativeChunkRef
	err := c.run(ctx, operation, uint64(len(data)), nil, func(ctx context.Context, retries *int) error {
		resolve := func(ctx context.Context, id uint64) ([]routing.Target, error) {
			return c.place(ctx, NativeChunkRef{PoolID: poolID, ChunkID: ChunkID(id)}, operation)
		}
		id, count, err := immutable.WriteOnce(ctx, poolID, data, c.base.attempts, c.ids.Next, resolve,
			func(ctx context.Context, target routing.Target, request *datapb.NativeChunkRequest) error {
				err := c.call(ctx, target, request, &datapb.NativeChunkReply{}, operation, "put")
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
	if len(dst) == 0 {
		return 0, nil
	}
	const operation = "native_read"
	var size uint64
	err := c.run(ctx, operation, uint64(len(dst)), &size, func(ctx context.Context, retries *int) error {
		targets, err := c.place(ctx, ref, operation)
		if err != nil {
			return err
		}
		*retries, err = immutable.FirstReply(ctx, targets, func(ctx context.Context, target routing.Target) error {
			request := immutable.NativeRequest(target, uint64(ref.ChunkID), datapb.NativeChunkRequest_READ)
			request.Offset, request.Length = uint64(offset), uint64(len(dst))
			reply := nativeReadReplyInto{destination: dst[:len(dst):len(dst)]}
			if err := c.call(ctx, target, request, &reply, operation, "read"); err != nil {
				return err
			}
			if len(reply.Data) > len(dst) {
				return ErrCorrupt
			}
			size = uint64(len(reply.Data))
			return nil
		})
		return err
	})
	if err == nil && size < uint64(len(dst)) {
		err = io.EOF
	}
	return int(size), err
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

func (c *nativeClient) DeleteChunk(ctx context.Context, ref NativeChunkRef) error {
	if !validNativeRef(ref) {
		return ErrInvalidArgument
	}
	const operation = "native_delete"
	return c.run(ctx, operation, 0, nil, func(ctx context.Context, retries *int) error {
		made := 0
		err := transport.DoWithPolicy(ctx, c.base.attempts, immutable.RetryNative, func(ctx context.Context) error {
			made++
			targets, err := c.place(ctx, ref, operation)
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
