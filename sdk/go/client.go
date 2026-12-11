// Package omnistore provides the Go client SDK for the OmniStore Chunk API.
package omnistore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	transportretry "omnistorage/sdk/go/internal/transport"
	"omnistorage/sdk/go/internal/transport/datardma"
	"omnistorage/sdk/go/internal/transport/datatcp"
)

var tracer = otel.Tracer("omnistore/sdk/go")

// Client is the public entry point for the OmniStore SDK.
//
// The concrete implementation owns monitor discovery, PG selection, leader
// refresh, and retry handling. Callers use chunk operations, not transport details.
type Client interface {
	ChunkStore
	ImmutableChunkStore
	// ReadChunkInto has ReadChunk's range/EOF semantics, but reuses buffer's
	// capacity when possible. The caller owns the returned bytes, which may
	// alias buffer or use a new allocation when the response is larger.
	// On error the buffer's content is unspecified. No wire memory is borrowed.
	ReadChunkInto(ctx context.Context, ref ChunkRef, off, length uint32, buffer []byte) ([]byte, error)
	Close() error
}

type client struct {
	transport *transportretry.DataRPC
	routing   *routing.Client
	attempts  int
	metrics   *sdkMetrics
	tracer    trace.Tracer
	chaser    immutable.Chaser

	mu     sync.Mutex
	closed bool
}

// New creates the MVP Go SDK client. Monitors may be host:port addresses of
// the Monitor gRPC endpoint, or host names/IPs, in which case the default
// Monitor gRPC port 3333 is used.
// Data requests use the configured transport policy and shared RPC contract.
func New(cfg Config) (Client, error) {
	if len(cfg.Monitors) == 0 {
		return nil, ErrInvalidArgument
	}
	switch cfg.DataTransport {
	case "", "tcp", "auto", "rdma":
	default:
		return nil, fmt.Errorf("%w: unknown data transport %q", ErrInvalidArgument, cfg.DataTransport)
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
	if cfg.ConnectionsPerOSD < 0 || cfg.ConnectionsPerOSD > 64 {
		return nil, ErrInvalidArgument
	}
	var rdma transportretry.Backend
	if cfg.DataTransport == "auto" || cfg.DataTransport == "rdma" {
		var err error
		rdma, err = datardma.New(cfg.RequestTimeout)
		if err != nil && (cfg.DataTransport == "rdma" || !errors.Is(err, datardma.ErrUnavailable)) {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
	}
	var tcp *datatcp.Client
	var tcpBackend transportretry.Backend
	if cfg.DataTransport != "rdma" {
		tcp = datatcp.New(cfg.DialTimeout, cfg.RequestTimeout, cfg.ConnectionsPerOSD)
		tcpBackend = tcp
	}
	transport := transportretry.NewDataRPC(tcpBackend, rdma)
	routingClient, err := routing.New(cfg.Monitors, transport)
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("create routing client: %w", err)
	}
	metrics, err := newSDKMetrics(cfg.MetricsRegisterer)
	if err != nil {
		_ = transport.Close()
		return nil, err
	}
	if tcp != nil {
		tcp.SetStageObserver(func(operation, stage string, objectBytes uint64, elapsed time.Duration, err error) {
			if metrics != nil {
				metrics.observeStageDuration(operation, "transport_"+stage, elapsed, err)
				metrics.observeObjectStageDuration(operation, "transport_"+stage, objectBytes, elapsed, err)
			}
		})
	}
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
	c.chaser.Close()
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
		if !target.Immutable && (operationName == "read" || operationName == "stat") &&
			errors.Is(err, transportretry.ErrUnknownOutcome) {
			err = fmt.Errorf("%w: %v", transportretry.ErrConnect, err)
		}
		if transportretry.ShouldRetry(err) {
			c.routing.Invalidate(ref.PoolID)
		}
		if target.OSDID > 0 && shouldExcludeOSD(err) {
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

// A transient object/PG busy response does not invalidate its Primary.
// Exclude only stale routing or retryable transport failures, not every
// retryable application status (which can otherwise blacklist a fixed Primary).
func shouldExcludeOSD(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var wireError *status.StatusError
	if errors.As(err, &wireError) {
		return wireError.Status == status.StatusNotLeader || wireError.Status == status.StatusOSDDown
	}
	return transportretry.ShouldRetry(err)
}

func (c *client) ReadAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error) {
	if err := validateRange(ref, off, len(p)); err != nil {
		return 0, err
	}
	data, err := c.readChunk(ctx, ref, off, uint32(len(p)), p[:len(p):len(p)])
	if err != nil {
		return 0, err
	}
	return copy(p, data), nil
}

func (c *client) ReadChunk(ctx context.Context, ref ChunkRef, off, length uint32) ([]byte, error) {
	return c.readChunk(ctx, ref, off, length, nil)
}

func (c *client) ReadChunkInto(ctx context.Context, ref ChunkRef, off, length uint32, buffer []byte) ([]byte, error) {
	return c.readChunk(ctx, ref, off, length, buffer)
}

// Reset is called by proto.Unmarshal before the generated decoder. Preserve
// only the caller-owned destination, never state/unknown fields from a retry.
// The generated codec copies bytes; it does not borrow pooled wire memory.
type readReplyInto struct {
	datapb.ReadReply
	destination []byte
}

func (r *readReplyInto) Reset() {
	r.ReadReply.Reset()
	r.Data = r.destination[:0]
}

func (c *client) readChunk(ctx context.Context, ref ChunkRef, off, length uint32, destination []byte) ([]byte, error) {
	if err := validateRange(ref, off, int(length)); err != nil {
		return nil, err
	}
	if length == 0 {
		return nil, nil
	}
	read := func(ctx context.Context, target routing.Target) ([]byte, error) {
		request := &datapb.ReadRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Offset:      uint64(off),
			Length:      uint64(length),
			Traceparent: traceparent(ctx),
		}
		response := &datapb.ReadReply{}
		var message gogoproto.Message = response
		if destination != nil {
			into := &readReplyInto{destination: destination[:0]}
			response = &into.ReadReply
			message = into
		}
		if err := c.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_read", request, message); err != nil {
			return nil, err
		}
		if err := dataStateError("read", response.GetState()); err != nil {
			return nil, err
		}
		return response.GetData(), nil
	}
	body, err := c.execute(ctx, ref, "read", uint64(length), read)
	if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrNotLeader) || errors.Is(err, ErrCorrupt) ||
		errors.Is(err, ErrNotFound) || errors.Is(err, transportretry.ErrUnknownOutcome) {
		body, err = c.backupImmutableRead(ctx, ref, off, length, read, err)
	}
	if err != nil {
		return nil, err
	}
	if uint64(len(body)) > uint64(length) {
		return nil, fmt.Errorf("%w: read response is larger than requested range", ErrUnavailable)
	}
	return body, nil
}

func (c *client) backupImmutableRead(ctx context.Context, ref ChunkRef, offset, length uint32,
	read func(context.Context, routing.Target) ([]byte, error), original error) ([]byte, error) {
	if c.checkOpen() != nil {
		return nil, original
	}
	if ctx == nil {
		ctx = context.Background()
	}
	targets, err := c.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if err != nil || len(targets) == 0 {
		return nil, original
	}
	var sawCorrupt bool
	for _, target := range targets[1:] {
		if !c.transport.Supports(target.Endpoints) {
			continue
		}
		body, err := read(ctx, target)
		if err != nil {
			continue
		}
		decision, err := c.routing.QueryImmutableDecision(ctx, ref.PoolID, target.PGID, immutablePlacementEpoch, ref.ChunkID)
		if err != nil {
			return nil, mapWireError(err)
		}
		switch decision.GetState() {
		case monitorpb.ImmutableDecisionResult_COMMITTED:
			if errors.Is(original, ErrNotFound) {
				body, err := c.repairMissingImmutableRead(ctx, ref, targets[0], target, decision, offset, length, body)
				if errors.Is(err, ErrCorrupt) {
					sawCorrupt = true
					continue
				}
				return body, err
			}
			if _, err := c.verifyImmutableRange(ctx, ref, target, decision, offset, length, body); err != nil {
				sawCorrupt = sawCorrupt || errors.Is(err, ErrCorrupt)
				continue
			}
			return body, nil
		case monitorpb.ImmutableDecisionResult_RESERVED, monitorpb.ImmutableDecisionResult_DELETED:
			return nil, ErrNotFound
		}
		return nil, original
	}
	primary := targets[0]
	decision, err := c.routing.QueryImmutableDecision(ctx, ref.PoolID, primary.PGID, immutablePlacementEpoch, ref.ChunkID)
	if err != nil || decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED {
		if err != nil && sawCorrupt {
			return nil, ErrCorrupt
		}
		if err == nil {
			switch decision.GetState() {
			case monitorpb.ImmutableDecisionResult_RESERVED, monitorpb.ImmutableDecisionResult_DELETED:
				return nil, ErrNotFound
			}
		}
		return nil, original
	}
	var digest [32]byte
	copy(digest[:], decision.GetSha256())
	for _, target := range targets {
		if !c.transport.Supports(target.Endpoints) {
			continue
		}
		attemptCtx, cancel := context.WithTimeout(ctx, time.Second)
		err := immutable.PublishReplica(attemptCtx, c.transport, primary.OSDID, target, immutablePlacementEpoch, ref.ChunkID, digest, decision.GetSize_())
		var body []byte
		if err == nil {
			body, err = read(attemptCtx, target)
		}
		if err == nil {
			_, err = c.verifyImmutableRange(attemptCtx, ref, target, decision, offset, length, body)
			sawCorrupt = sawCorrupt || errors.Is(err, ErrCorrupt)
		}
		cancel()
		if err != nil {
			continue
		}
		current, err := c.routing.QueryImmutableDecision(ctx, ref.PoolID, primary.PGID, immutablePlacementEpoch, ref.ChunkID)
		if err != nil {
			return nil, mapWireError(err)
		}
		if current.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED || current.GetSize_() != decision.GetSize_() || !bytes.Equal(current.GetSha256(), digest[:]) {
			return nil, ErrNotFound
		}
		return body, nil
	}
	if sawCorrupt {
		return nil, ErrCorrupt
	}
	if errors.Is(original, ErrNotFound) {
		return nil, fmt.Errorf("%w: committed immutable payload is not readable from any replica", ErrUnavailable)
	}
	return nil, original
}

func (c *client) verifyImmutableRange(ctx context.Context, ref ChunkRef, source routing.Target,
	decision *monitorpb.ImmutableDecisionResult, offset, length uint32, body []byte) ([]byte, error) {
	size := decision.GetSize_()
	if size > MaxChunkSize {
		return nil, ErrCorrupt
	}
	request := &datapb.ReadRequest{PoolId: ref.PoolID, PgId: source.PGID,
		ObjectName: []byte(ref.ChunkID), Length: uint64(size)}
	reply := &datapb.ReadReply{}
	if err := c.transport.CallProto(ctx, source.Endpoints, dataRPCService, "process_read", request, reply); err != nil {
		return nil, mapWireError(err)
	}
	if err := dataStateError("read", reply.GetState()); err != nil {
		return nil, mapWireError(err)
	}
	payload := reply.GetData()
	if !immutable.MatchesCommittedRead(payload, decision.GetSha256(), size, offset, length, body) {
		return nil, ErrCorrupt
	}
	return payload, nil
}

func (c *client) repairMissingImmutableRead(ctx context.Context, ref ChunkRef, primary, source routing.Target,
	decision *monitorpb.ImmutableDecisionResult, offset, length uint32, body []byte) ([]byte, error) {
	payload, err := c.verifyImmutableRange(ctx, ref, source, decision, offset, length, body)
	if err != nil {
		return nil, err
	}
	repairCtx, cancel := context.WithTimeout(ctx, time.Second)
	err = immutable.RepairPrimary(repairCtx, c.transport, primary, immutablePlacementEpoch, ref.ChunkID, payload)
	cancel()
	if err != nil {
		current, queryErr := c.routing.QueryImmutableDecision(ctx, ref.PoolID, primary.PGID, immutablePlacementEpoch, ref.ChunkID)
		if queryErr != nil {
			return nil, mapWireError(queryErr)
		}
		if current.GetState() == monitorpb.ImmutableDecisionResult_DELETED {
			return nil, ErrNotFound
		}
		if current.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED ||
			current.GetSize_() != decision.GetSize_() || !bytes.Equal(current.GetSha256(), decision.GetSha256()) {
			return nil, mapWireError(err)
		}
	}
	return body, nil
}

func (c *client) WriteAt(ctx context.Context, ref ChunkRef, off uint32, p []byte) (int, error) {
	if err := validateRange(ref, off, len(p)); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	_, err := c.execute(ctx, ref, "write", uint64(len(p)), func(ctx context.Context, target routing.Target) ([]byte, error) {
		if target.Immutable {
			return nil, ErrUnsupported
		}
		request := &datapb.WriteRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Offset:      uint64(off),
			Data:        p,
			Traceparent: traceparent(ctx),
		}
		response := &datapb.WriteReply{}
		if err := c.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_write", request, response); err != nil {
			return nil, err
		}
		return nil, dataStateError("write", response.GetState())
	})
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *client) PutChunk(ctx context.Context, ref ChunkRef, data []byte) error {
	if err := validateRange(ref, 0, len(data)); err != nil {
		return err
	}
	if err := c.checkOpen(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	isImmutable, err := c.routing.IsImmutable(ctx, ref.PoolID, ref.ChunkID)
	if err != nil {
		return mapWireError(err)
	}
	if !isImmutable {
		return ErrUnsupported
	}
	return mapWireError(immutable.Put(ctx, c.routing, c.transport, &c.chaser, ref.PoolID, immutablePlacementEpoch, ref.ChunkID, data))
}

const immutablePlacementEpoch = 1

func (c *client) Stat(ctx context.Context, ref ChunkRef) (ChunkInfo, error) {
	if err := validateRef(ref); err != nil {
		return ChunkInfo{}, err
	}
	stat := func(ctx context.Context, target routing.Target) ([]byte, error) {
		request := &datapb.StatRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Traceparent: traceparent(ctx),
		}
		response := &datapb.StatReply{}
		if err := c.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_stat", request, response); err != nil {
			return nil, err
		}
		if err := dataStateError("stat", response.GetState()); err != nil {
			return nil, err
		}
		return encodeSize(response.GetSize_()), nil
	}
	body, err := c.execute(ctx, ref, "stat", 0, stat)
	if err == nil {
		return ChunkInfo{Size: decodeSize(body)}, nil
	}
	if !(errors.Is(err, ErrNotFound) || errors.Is(err, ErrUnavailable) || errors.Is(err, ErrNotLeader) ||
		errors.Is(err, ErrUnknownOutcome)) || c.checkOpen() != nil {
		return ChunkInfo{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	targets, resolveErr := c.routing.ResolveImmutableReplicas(ctx, ref.PoolID, ref.ChunkID)
	if resolveErr != nil || len(targets) == 0 {
		return ChunkInfo{}, err
	}
	for _, target := range targets[1:] {
		if !c.transport.Supports(target.Endpoints) {
			continue
		}
		attemptCtx, cancel := context.WithTimeout(ctx, time.Second)
		body, statErr := stat(attemptCtx, target)
		cancel()
		if statErr != nil {
			continue
		}
		decision, queryErr := c.routing.QueryImmutableDecision(ctx, ref.PoolID, target.PGID, immutablePlacementEpoch, ref.ChunkID)
		if queryErr != nil {
			return ChunkInfo{}, mapWireError(queryErr)
		}
		if decision.GetState() != monitorpb.ImmutableDecisionResult_COMMITTED {
			return ChunkInfo{}, ErrNotFound
		}
		if size := decodeSize(body); uint64(size) == uint64(decision.GetSize_()) {
			return ChunkInfo{Size: size}, nil
		}
	}
	decision, queryErr := c.routing.QueryImmutableDecision(ctx, ref.PoolID, targets[0].PGID, immutablePlacementEpoch, ref.ChunkID)
	if queryErr == nil {
		switch decision.GetState() {
		case monitorpb.ImmutableDecisionResult_COMMITTED:
			return ChunkInfo{Size: decision.GetSize_()}, nil
		case monitorpb.ImmutableDecisionResult_RESERVED, monitorpb.ImmutableDecisionResult_DELETED:
			return ChunkInfo{}, ErrNotFound
		}
	}
	return ChunkInfo{}, err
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

	immutablePool, err := c.routing.IsImmutable(traceCtx, poolID, prefix)
	if err != nil {
		requestErr = mapWireError(err)
		return nil, false, "", requestErr
	}
	if immutablePool {
		attemptsMade++
		page, err := c.routing.ListImmutablePage(traceCtx, poolID, prefix, marker, limit)
		if err != nil {
			requestErr = mapWireError(err)
			return nil, false, "", requestErr
		}
		if page != nil {
			entries := make([]ChunkEntry, 0, len(page.GetEntries()))
			for _, entry := range page.GetEntries() {
				entries = append(entries, ChunkEntry{ChunkID: string(entry.GetName()), Size: entry.GetSize_()})
			}
			next := string(page.GetNextMarker())
			return entries, next != "", next, nil
		}
		attemptsMade--
	}

	var entries []ChunkEntry
	var hasMore bool
	var nextMarker string
	err = transportretry.Do(traceCtx, c.attempts, func(ctx context.Context) error {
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
			if callErr := c.transport.CallProto(dataCtx, target.Endpoints, dataRPCService, "process_list", request, response); callErr != nil {
				c.routing.Invalidate(poolID)
				c.metrics.observeStage("list", "data_rpc", dataStarted, callErr)
				endSpan(dataSpan, &callErr)()
				return callErr
			}
			if stateErr := dataStateError("list", response.GetState()); stateErr != nil {
				if transportretry.ShouldRetry(stateErr) {
					c.routing.Invalidate(poolID)
				}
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
	if err := c.checkOpen(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	isImmutable, err := c.routing.IsImmutable(ctx, ref.PoolID, ref.ChunkID)
	if err != nil {
		return mapWireError(err)
	}
	if isImmutable {
		return mapWireError(immutable.Delete(ctx, c.routing, ref.PoolID, immutablePlacementEpoch, ref.ChunkID))
	}
	_, err = c.execute(ctx, ref, "delete", 0, func(ctx context.Context, target routing.Target) ([]byte, error) {
		request := &datapb.DeleteRequest{
			PoolId: ref.PoolID, PgId: target.PGID, ObjectName: []byte(ref.ChunkID),
			Traceparent: traceparent(ctx),
		}
		response := &datapb.DeleteReply{}
		if err := c.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_delete", request, response); err != nil {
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
	case -17:
		return ErrConflict
	case -116:
		return ErrDeleted
	case -95:
		return ErrUnsupported
	case -34:
		return ErrOutOfRange
	case -84:
		return ErrCorrupt
	case -11, -16:
		statusCode = status.StatusRetryLater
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
