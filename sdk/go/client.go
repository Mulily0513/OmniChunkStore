// Package omnistore provides the Go client SDK for the OmniStore Chunk API.
package omnistore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"omnistorage/sdk/go/internal/immutable"
	"omnistorage/sdk/go/internal/mutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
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

	mu     sync.Mutex
	closed bool
}

// New creates the MVP Go SDK client. Monitors may be host:port addresses of
// the Monitor gRPC endpoint, or host names/IPs, in which case the default
// Monitor gRPC port 3333 is used.
// Data requests use the configured transport policy and shared RPC contract.
func New(cfg Config) (Client, error) {
	concrete, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	return concrete, nil
}

func newClient(cfg Config) (*client, error) {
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

func (c *client) observeRequest(ctx context.Context, operation string, requestBytes uint64,
	responseBytes *uint64, run func(context.Context, *int) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	traceCtx, span := c.tracer.Start(ctx, "sdk."+operation)
	started := time.Now()
	retries := 0
	err := mapWireError(run(traceCtx, &retries))
	var size uint64
	if responseBytes != nil && err == nil {
		size = *responseBytes
	}
	c.metrics.observe(operation, started, requestBytes, size, retries, err)
	endSpan(span, err)
	return err
}

func (c *client) observeStage(ctx context.Context, operation, stage string, run func(context.Context) error) error {
	ctx, span := c.tracer.Start(ctx, "sdk."+stage)
	started := time.Now()
	err := run(ctx)
	c.metrics.observeStage(operation, stage, started, err)
	endSpan(span, err)
	return err
}

type targetCall func(context.Context, routing.Target) error
type directCall func(context.Context, routing.Placement, targetCall) (int, error)

func (c *client) execute(ctx context.Context, ref ChunkRef, operation string, size uint64,
	responseBytes *uint64, call targetCall, direct directCall) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	return c.observeRequest(ctx, operation, size, responseBytes, func(ctx context.Context, retries *int) error {
		place := func(ctx context.Context) (routing.Placement, error) {
			var placement routing.Placement
			err := c.observeStage(ctx, operation, "placement", func(ctx context.Context) error {
				var err error
				placement, err = c.routing.Place(ctx, ref.PoolID, ref.ChunkID)
				return err
			})
			return placement, err
		}
		var placement routing.Placement
		made := 0
		err := transportretry.Do(ctx, c.attempts, func(ctx context.Context) error {
			made++
			var err error
			placement, err = place(ctx)
			return err
		})
		if made > 1 {
			*retries = made - 1
		}
		if err != nil {
			return err
		}
		if placement.Immutable() {
			if direct == nil {
				return ErrUnsupported
			}
			count, err := direct(ctx, placement, c.observeRPC(operation, call))
			*retries += count
			return err
		}
		if call == nil {
			return ErrUnsupported
		}
		count, err := mutable.Execute(ctx, c.routing, ref.PoolID, placement, c.attempts-*retries,
			operation == "read" || operation == "stat", place,
			func(ctx context.Context, placement routing.Placement) (routing.Target, error) {
				var target routing.Target
				err := c.observeStage(ctx, operation, "leader_resolution", func(ctx context.Context) error {
					var err error
					target, err = c.routing.ResolveLeader(ctx, placement)
					return err
				})
				return target, err
			}, c.observeRPC(operation, call))
		*retries += count
		return err
	})
}

func (c *client) observeRPC(operation string, call targetCall) targetCall {
	return func(ctx context.Context, target routing.Target) error {
		return c.observeStage(ctx, operation, "data_rpc", func(ctx context.Context) error {
			return call(ctx, target)
		})
	}
}

func backupRead(ctx context.Context, placement routing.Placement, call targetCall) (int, error) {
	return immutable.FirstReply(ctx, placement.Replicas(), call)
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
	var body []byte
	var responseBytes uint64
	err := c.execute(ctx, ref, "read", uint64(length), &responseBytes, func(ctx context.Context, target routing.Target) error {
		request := &datapb.ReadRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Offset:      uint64(off),
			Length:      uint64(length),
			Traceparent: traceparent(ctx),
		}
		if target.Immutable {
			request.ImmutableEpoch = immutable.Epoch
		}
		response := &datapb.ReadReply{}
		var message gogoproto.Message = response
		if destination != nil {
			into := &readReplyInto{destination: destination[:0]}
			response = &into.ReadReply
			message = into
		}
		if err := c.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_read", request, message); err != nil {
			return err
		}
		if err := readStateError("read", target, response.GetState()); err != nil {
			return err
		}
		if uint64(len(response.GetData())) > uint64(length) {
			return fmt.Errorf("%w: read response is larger than requested range", ErrUnavailable)
		}
		body = response.GetData()
		responseBytes = uint64(len(body))
		return nil
	}, backupRead)
	if err != nil {
		return nil, err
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
	err := c.execute(ctx, ref, "write", uint64(len(p)), nil, func(ctx context.Context, target routing.Target) error {
		reply, err := mutable.Write(ctx, c.transport, target, ref.ChunkID, off, p, traceparent(ctx))
		if err != nil {
			return err
		}
		return mutable.MutationError(dataStateError("write", reply.GetState()), reply.GetNotAdmitted(), reply.GetLeader())
	}, nil)
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *client) PutChunk(ctx context.Context, ref ChunkRef, data []byte) error {
	if err := validateRange(ref, 0, len(data)); err != nil {
		return err
	}
	return c.execute(ctx, ref, "put", uint64(len(data)), nil, nil, c.replicateImmutable(ref, data, false))
}

func (c *client) replicateImmutable(ref ChunkRef, data []byte, deleting bool) directCall {
	return func(ctx context.Context, placement routing.Placement, _ targetCall) (int, error) {
		operation := "put"
		if deleting {
			operation = "delete"
		}
		return immutable.Replicate(ctx, placement.Replicas(), ref.ChunkID, data, deleting, c.attempts,
			func(ctx context.Context, target routing.Target, request *datapb.ImmutableReplicaRequest) error {
				return c.observeStage(ctx, operation, "data_rpc", func(ctx context.Context) error {
					request.Traceparent = traceparent(ctx)
					state, err := immutable.Send(ctx, c.transport, target, request)
					if err != nil {
						return err
					}
					return dataStateError(operation, state)
				})
			})
	}
}

func (c *client) Stat(ctx context.Context, ref ChunkRef) (ChunkInfo, error) {
	if err := validateRef(ref); err != nil {
		return ChunkInfo{}, err
	}
	var info ChunkInfo
	responseBytes := uint64(4)
	err := c.execute(ctx, ref, "stat", 0, &responseBytes, func(ctx context.Context, target routing.Target) error {
		request := &datapb.StatRequest{
			PoolId:      ref.PoolID,
			PgId:        target.PGID,
			ObjectName:  []byte(ref.ChunkID),
			Traceparent: traceparent(ctx),
		}
		if target.Immutable {
			request.ImmutableEpoch = immutable.Epoch
		}
		response := &datapb.StatReply{}
		if err := c.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_stat", request, response); err != nil {
			return err
		}
		if err := readStateError("stat", target, response.GetState()); err != nil {
			return err
		}
		info.Size = response.GetSize_()
		return nil
	}, backupRead)
	return info, err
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
	return c.listChunks(ctx, poolID, prefix, marker, limit)
}

func (c *client) Delete(ctx context.Context, ref ChunkRef) error {
	if err := validateRef(ref); err != nil {
		return err
	}
	return c.execute(ctx, ref, "delete", 0, nil, func(ctx context.Context, target routing.Target) error {
		reply, err := mutable.Delete(ctx, c.transport, target, ref.ChunkID, traceparent(ctx))
		if err != nil {
			return err
		}
		return mutable.MutationError(dataStateError("delete", reply.GetState()), reply.GetNotAdmitted(), reply.GetLeader())
	}, c.replicateImmutable(ref, nil, true))
}

const dataRPCService = "osd.rpc_service_osd"

func readStateError(operation string, target routing.Target, state int32) error {
	if target.Immutable && (state == -144 || state == -162) {
		return fmt.Errorf("%w: OSD %d has no local immutable PG %d", ErrUnavailable, target.OSDID, target.PGID)
	}
	return dataStateError(operation, state)
}

func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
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
	case "write", "put":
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
	case -144, -148:
		statusCode = status.StatusPGRouteMiss
	case -11, -16:
		statusCode = status.StatusRetryLater
	case -2, -162:
		statusCode = status.StatusNotFound
	case -22:
		statusCode = status.StatusInvalidRequest
	case -135:
		statusCode = status.StatusNotLeader
	case -143:
		statusCode = status.StatusNotLeader
	case -146, -149, -150, -161:
		statusCode = status.StatusOSDDown
	case -152:
		statusCode = status.StatusPGInitializing
	case -147, -153, -154:
		statusCode = status.StatusRetryLater
	default:
		statusCode = status.StatusInternalError
	}
	return &status.StatusError{Service: status.ServiceOSD, Opcode: opcode, Status: statusCode}
}
