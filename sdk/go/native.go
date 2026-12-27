package omnistore

import (
	"context"
	"errors"
	"fmt"
	"github.com/gogo/protobuf/proto"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"math"
	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
	"sync"
	"time"
)

type ChunkID uint64

type NativeChunkRef struct {
	PoolID  uint64
	ChunkID ChunkID
}

// NativeClient operates on allocator-owned Write Once chunks, not legacy string keys.
type NativeClient interface {
	// PutChunk borrows data until it returns and returns a reference only after the pool's durable write policy is met.
	PutChunk(ctx context.Context, poolID uint64, data []byte) (NativeChunkRef, error)
	ReadAt(ctx context.Context, ref NativeChunkRef, offset uint32, dst []byte) (int, error)
	StatChunk(ctx context.Context, ref NativeChunkRef) (ChunkInfo, error)
	DeleteChunk(ctx context.Context, ref NativeChunkRef) error
	Close() error
}

type nativeClient struct {
	readPolicy     immutable.ReadPolicy
	hedges         immutable.HedgeBudget
	requestTimeout time.Duration
	health         health.Tracker
	base           *client
	ids            *immutable.ChunkIDAllocator
	mu             sync.Mutex
	closed         bool
	requests       map[*context.CancelFunc]struct{}
	active         sync.WaitGroup
	close          sync.Once
	closeErr       error
	closeMetrics   func()
	readLeases     int32
	maxReadLeases  int32
}

func NewNative(cfg Config) (NativeClient, error) {
	if cfg.NativeRequestTimeout < 0 || cfg.BackupRead.Inflight < 0 || cfg.BackupRead.Inflight > 128 ||
		cfg.BackupRead.PerOSD < 0 || cfg.BackupRead.PerOSD > 128 || cfg.BackupRead.Delay < 0 {
		return nil, ErrInvalidArgument
	}
	if cfg.BackupRead.PerOSD == 0 {
		cfg.BackupRead.PerOSD = 1
	}
	base, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	native := &nativeClient{base: base, readPolicy: immutable.NewReadPolicy(), requests: make(map[*context.CancelFunc]struct{}), maxReadLeases: int32(nativePayloadSlots(cfg) - 1),
		requestTimeout: cfg.NativeRequestTimeout,
		hedges:         immutable.HedgeBudget{Delay: cfg.BackupRead.Delay, Limit: cfg.BackupRead.Inflight, PerOSD: cfg.BackupRead.PerOSD},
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
	}
	if cfg.MetricsRegisterer != nil {
		collector := newOSDHealthMetrics(&native.health)
		if err := cfg.MetricsRegisterer.Register(collector); err != nil {
			native.Close()
			return nil, fmt.Errorf("register SDK OSD health metrics: %w", err)
		}
		native.closeMetrics = func() { cfg.MetricsRegisterer.Unregister(collector) }
	}
	if base.metrics != nil {
		native.readPolicy.OnAttempt = base.metrics.observeReplicaAttempt
	}
	if base.metrics != nil && cfg.BackupRead.Inflight > 0 {
		native.hedges.OnLaunch = base.metrics.backupLaunched.Inc
		native.hedges.OnWin = base.metrics.backupWon.Inc
	}
	return native, nil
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
		c.hedges.Wait()
		if c.closeMetrics != nil {
			c.closeMetrics()
		}
		c.closeErr = c.base.Close()
	})
	return c.closeErr
}

func (c *nativeClient) run(ctx context.Context, operation string, size uint64, responseBytes *uint64,
	run func(context.Context, *int) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var cancel context.CancelFunc
	if c.requestTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, c.requestTimeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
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

func validNativeRef(ref NativeChunkRef) bool {
	return ref.PoolID > 0 && ref.PoolID <= math.MaxInt32 && ref.ChunkID != 0
}
