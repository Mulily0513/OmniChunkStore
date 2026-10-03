// Package omnistore provides the Go client SDK for the OmniStore Chunk API.
package omnistore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	transportretry "omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

var tracer = otel.Tracer("omnistore/sdk/go")

// Client is the public entry point for the OmniStore SDK.
//
// The concrete implementation owns monitor discovery, PG selection, leader
// refresh, and retry handling. Callers only depend on ChunkStore.
type Client interface {
	ChunkStore
	Close() error
}

type client struct {
	transport *datatcp.Client
	routing   *routing.Client
	attempts  int
	metrics   *sdkMetrics
	tracer    trace.Tracer

	mu     sync.Mutex
	closed bool
}

// New creates the MVP Go SDK client. Monitors may be host:port addresses of
// the Monitor gRPC endpoint, or host names/IPs, in which case the default
// Monitor gRPC port 3333 is used.
// Data requests use the shared data-plane Protobuf RPC contract. The Go SDK
// currently selects its TCP implementation; C++ clients may select TCP or
// RDMA behind the same service and method names.
func New(cfg Config) (Client, error) {
	if len(cfg.Monitors) == 0 {
		return nil, ErrInvalidArgument
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.MaxRetries < 0 {
		return nil, ErrInvalidArgument
	}
	transport := datatcp.New(cfg.DialTimeout, cfg.RequestTimeout)
	routingClient, err := routing.New(cfg.Monitors, transport)
	if err != nil {
		return nil, fmt.Errorf("create routing client: %w", err)
	}
	metrics, err := newSDKMetrics(cfg.MetricsRegisterer)
	if err != nil {
		return nil, err
	}
	transport.SetStageObserver(func(stage string, elapsed time.Duration, err error) {
		if metrics != nil {
			metrics.observeStageDuration("data_rpc", "transport_"+stage, elapsed, err)
		}
	})
	routingClient.SetMonitorStageObserver(func(stage string, elapsed time.Duration, err error) {
		if metrics != nil {
			metrics.observeStageDuration("placement", "monitor_"+stage, elapsed, err)
		}
	})
	provider := cfg.TracerProvider
	var sdkTracer trace.Tracer
	if provider != nil {
		sdkTracer = provider.Tracer("omnistore/sdk/go")
	} else {
		sdkTracer = tracer
	}
	return &client{
		transport: transport,
		routing:   routingClient,
		attempts:  cfg.MaxRetries + 1,
		metrics:   metrics,
		tracer:    sdkTracer,
	}, nil
}

func (c *client) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return c.transport.Close()
}

func (c *client) checkOpen() error {
	if c == nil {
		return ErrUnavailable
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return ErrUnavailable
	}
	return nil
}

func (c *client) execute(ctx context.Context, ref ChunkRef, operationName string, requestBytes uint64,
	operation func(context.Context, routing.Target) ([]byte, error)) ([]byte, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateRef(ref); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	traceCtx, span := c.tracer.Start(ctx, "sdk."+operationName)
	started := time.Now()
	attemptsMade := 0
	excludedOSDs := make(map[int32]struct{})
	var response []byte
	var requestErr error
	defer func() {
		c.metrics.observe(operationName, started, requestBytes, uint64(len(response)), attemptsMade-1, requestErr)
		endSpan(span, &requestErr)()
	}()
	err := transportretry.Do(traceCtx, c.attempts, func(ctx context.Context) error {
		attemptsMade++
		placementCtx, placementSpan := c.tracer.Start(ctx, "sdk.placement")
		placementStarted := time.Now()
		target, err := c.routing.ResolveWithExcludedOSDs(
			placementCtx, ref.PoolID, ref.ChunkID, excludedOSDs)
		c.metrics.observeStage(operationName, "placement", placementStarted, err)
		endSpan(placementSpan, &err)()
		if err != nil {
			return err
		}

		dataCtx, dataSpan := c.tracer.Start(ctx, "sdk.data_rpc")
		dataStarted := time.Now()
		response, err = operation(dataCtx, target)
		c.metrics.observeStage(operationName, "data_rpc", dataStarted, err)
		endSpan(dataSpan, &err)()
		if err != nil && target.OSDID > 0 && transportretry.ShouldRetry(err) &&
			!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			excludedOSDs[target.OSDID] = struct{}{}
		}
		return err
	})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			requestErr = err
			return nil, err
		}
		requestErr = mapWireError(err)
		return nil, requestErr
	}
	return response, nil
}

func (c *client) ReadAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error) {
	if err := validateRange(ref, off, len(p)); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	body, err := c.execute(ctx, ref, "read", uint64(len(p)), func(ctx context.Context, target routing.Target) ([]byte, error) {
		request := &datapb.ReadRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Offset:      uint64(off),
			Length:      uint64(len(p)),
			Traceparent: traceparent(ctx),
		}
		response := &datapb.ReadReply{}
		if err := c.transport.CallProto(ctx, target.Address(), dataRPCService, "process_read", request, response); err != nil {
			return nil, err
		}
		if err := dataStateError("read", response.GetState()); err != nil {
			return nil, err
		}
		return response.GetData(), nil
	})
	if err != nil {
		return 0, err
	}
	data := body
	if len(data) > len(p) {
		return 0, fmt.Errorf("%w: read response is larger than requested range", ErrUnavailable)
	}
	copy(p, data)
	return len(data), nil
}

func (c *client) WriteAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error) {
	if err := validateRange(ref, off, len(p)); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	_, err := c.execute(ctx, ref, "write", uint64(len(p)), func(ctx context.Context, target routing.Target) ([]byte, error) {
		request := &datapb.WriteRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Offset:      uint64(off),
			Data:        p,
			Traceparent: traceparent(ctx),
		}
		response := &datapb.WriteReply{}
		if err := c.transport.CallProto(ctx, target.Address(), dataRPCService, "process_write", request, response); err != nil {
			return nil, err
		}
		return nil, dataStateError("write", response.GetState())
	})
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *client) Stat(ctx context.Context, ref ChunkRef) (ChunkInfo, error) {
	if err := validateRef(ref); err != nil {
		return ChunkInfo{}, err
	}
	body, err := c.execute(ctx, ref, "stat", 0, func(ctx context.Context, target routing.Target) ([]byte, error) {
		request := &datapb.StatRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Traceparent: traceparent(ctx),
		}
		response := &datapb.StatReply{}
		if err := c.transport.CallProto(ctx, target.Address(), dataRPCService, "process_stat", request, response); err != nil {
			return nil, err
		}
		if err := dataStateError("stat", response.GetState()); err != nil {
			return nil, err
		}
		return encodeSize(response.GetSize_()), nil
	})
	if err != nil {
		return ChunkInfo{}, err
	}
	size := decodeSize(body)
	return ChunkInfo{Size: size}, nil
}

func (c *client) ListChunks(ctx context.Context, poolID uint64, prefix, marker string, limit uint32) (
	[]ChunkEntry, bool, string, error) {
	if err := c.checkOpen(); err != nil {
		return nil, false, "", err
	}
	if poolID == 0 || limit == 0 {
		return nil, false, "", ErrInvalidArgument
	}
	if len(prefix) > int(^uint16(0)) || len(marker) > int(^uint16(0)) {
		return nil, false, "", ErrInvalidArgument
	}
	if ctx == nil {
		ctx = context.Background()
	}
	traceCtx, span := c.tracer.Start(ctx, "sdk.list")
	started := time.Now()
	attemptsMade := 0
	var requestErr error
	defer func() {
		c.metrics.observe("list", started, 0, 0, attemptsMade-1, requestErr)
		endSpan(span, &requestErr)()
	}()

	var entries []ChunkEntry
	var hasMore bool
	var nextMarker string
	err := transportretry.Do(traceCtx, c.attempts, func(ctx context.Context) error {
		attemptsMade++
		placementCtx, placementSpan := c.tracer.Start(ctx, "sdk.placement")
		placementStarted := time.Now()
		targets, err := c.routing.ListPGs(placementCtx, poolID)
		c.metrics.observeStage("list", "placement", placementStarted, err)
		endSpan(placementSpan, &err)()
		if err != nil {
			return err
		}

		all := make([]ChunkEntry, 0)
		seen := make(map[string]struct{})
		anyMore := false
		for _, target := range targets {
			dataStarted := time.Now()
			dataCtx, dataSpan := c.tracer.Start(ctx, "sdk.data_rpc")
			request := &datapb.ListRequest{
				PoolId: uint64(poolID), PgId: target.PGID,
				Prefix: []byte(prefix), Marker: []byte(marker), Limit: limit,
				Traceparent: traceparent(dataCtx),
			}
			response := &datapb.ListReply{}
			if callErr := c.transport.CallProto(dataCtx, target.Address(), dataRPCService, "process_list", request, response); callErr != nil {
				c.metrics.observeStage("list", "data_rpc", dataStarted, callErr)
				endSpan(dataSpan, &callErr)()
				return callErr
			}
			if stateErr := dataStateError("list", response.GetState()); stateErr != nil {
				c.metrics.observeStage("list", "data_rpc", dataStarted, stateErr)
				endSpan(dataSpan, &stateErr)()
				return stateErr
			}
			c.metrics.observeStage("list", "data_rpc", dataStarted, nil)
			endSpan(dataSpan, &err)()
			anyMore = anyMore || response.GetHasMore()
			for _, entry := range response.GetEntries() {
				objectID := string(entry.GetObjectName())
				if _, ok := seen[objectID]; ok {
					continue
				}
				seen[objectID] = struct{}{}
				all = append(all, ChunkEntry{ChunkID: objectID, Size: entry.GetSize_()})
			}
		}

		// Each PG was queried with the same exclusive marker. Merging and
		// sorting the per-PG pages therefore gives the next globally ordered
		// page without requiring a global object index.
		sort.Slice(all, func(i, j int) bool { return all[i].ChunkID < all[j].ChunkID })
		if uint64(len(all)) > uint64(limit) {
			all = all[:limit]
			anyMore = true
		}
		if len(all) == 0 && anyMore {
			return fmt.Errorf("list returned more data without advancing the marker")
		}
		entries = all
		hasMore = anyMore
		if hasMore {
			nextMarker = entries[len(entries)-1].ChunkID
			if nextMarker <= marker {
				return fmt.Errorf("list marker did not advance: %q", nextMarker)
			}
		} else {
			nextMarker = ""
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			requestErr = err
			return nil, false, "", err
		}
		requestErr = mapWireError(err)
		return nil, false, "", requestErr
	}
	return entries, hasMore, nextMarker, nil
}

func (c *client) Delete(ctx context.Context, ref ChunkRef) error {
	if err := validateRef(ref); err != nil {
		return err
	}
	_, err := c.execute(ctx, ref, "delete", 0, func(ctx context.Context, target routing.Target) ([]byte, error) {
		request := &datapb.DeleteRequest{
			PoolId: ref.PoolID, PgId: target.PGID, ObjectName: []byte(ref.ChunkID),
			Traceparent: traceparent(ctx),
		}
		response := &datapb.DeleteReply{}
		if err := c.transport.CallProto(ctx, target.Address(), dataRPCService, "process_delete", request, response); err != nil {
			return nil, err
		}
		return nil, dataStateError("delete", response.GetState())
	})
	return err
}

const dataRPCService = "osd.rpc_service_osd"

func endSpan(span trace.Span, err *error) func() {
	return func() {
		if err != nil && *err != nil {
			span.RecordError(*err)
			span.SetStatus(codes.Error, (*err).Error())
		}
		span.End()
	}
}

func traceparent(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

func dataStateError(operation string, state int32) error {
	if state == 0 {
		return nil
	}
	// Keep the wire status visible to the common retry layer.  Returning only
	// the public ErrNotLeader/ErrUnavailable sentinel here loses the original
	// transient status before transport.Do gets a chance to classify it.  That
	// made a request sent during PG leader election fail permanently even though
	// the placement lookup on the next attempt could have found the new leader.
	opcode := uint8(0)
	switch operation {
	case "read":
		opcode = status.OpReadObject
	case "write":
		opcode = status.OpWriteObject
	case "stat":
		opcode = status.OpStatObject
	case "delete":
		opcode = status.OpDeleteObject
	case "list":
		opcode = status.OpListObjects
	}
	statusCode := status.StatusInternalError
	switch state {
	case -2, -144, -162:
		statusCode = status.StatusNotFound
	case -22:
		statusCode = status.StatusInvalidRequest
	case -135:
		statusCode = status.StatusNotLeader
	case -143, -147, -149, -150, -152, -153, -154, -161:
		statusCode = status.StatusRetryLater
	default:
		statusCode = status.StatusInternalError
	}
	return &status.StatusError{Service: status.ServiceOSD, Opcode: opcode, Status: statusCode}
}

func encodeSize(size uint32) []byte {
	return []byte{byte(size), byte(size >> 8), byte(size >> 16), byte(size >> 24)}
}

func decodeSize(data []byte) uint32 {
	if len(data) < 4 {
		return 0
	}
	return uint32(data[0]) | uint32(data[1])<<8 | uint32(data[2])<<16 | uint32(data[3])<<24
}
