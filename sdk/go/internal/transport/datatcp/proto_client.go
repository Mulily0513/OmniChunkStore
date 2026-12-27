package datatcp

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/transport"
)

// The data-plane RPC frame is shared with the C++ ChunkServer transport.  The
// frame is deliberately small and transport-neutral: TCP and RDMA carry the
// same service/method names and Protobuf body.
const (
	protobufRPCMagic      uint32 = 0x46525443 // FRTC
	protobufRPCVersion    uint16 = 1
	protobufRPCResponse   uint16 = 1 << 0
	protobufRPCHeaderSize        = 32
	protobufRPCMaxService        = 256
	protobufRPCMaxMethod         = 256
	protobufRPCMaxBody           = 64 * 1024 * 1024
)

// ProtoRPCError is returned when the ChunkServer rejects the RPC frame before
// it can produce an application-level response.
type ProtoRPCError struct {
	Service string
	Method  string
	Status  uint32
}

// Map only the supported SDK operations. Arbitrary RPC method/service names
// must not become metric labels with unbounded cardinality.
func rpcOperation(method string) string {
	switch method {
	case "process_read":
		return "read"
	case "process_write":
		return "write"
	case "process_stat":
		return "stat"
	case "process_list":
		return "list"
	case "process_delete":
		return "delete"
	default:
		return "other"
	}
}

// Use the requested range for reads (known even before a response arrives),
// and payload length for writes. Other/control RPCs carry no object bytes.
// Generated protobuf getters avoid coupling transport to a specific message.
func rpcObjectBytes(method string, request gogoproto.Message) uint64 {
	switch method {
	case "process_read":
		if r, ok := request.(interface{ GetLength() uint64 }); ok {
			return r.GetLength()
		}
	case "process_write":
		if r, ok := request.(interface{ GetData() []byte }); ok {
			return uint64(len(r.GetData()))
		}
	}
	return 0
}

func wireOperation(method string, request gogoproto.Message) string {
	if method != "process_native_chunk" {
		return rpcOperation(method)
	}
	native, ok := request.(*datapb.NativeChunkRequest)
	if !ok {
		return "other"
	}
	switch native.GetOperation() {
	case datapb.NativeChunkRequest_READ:
		return "native_read"
	case datapb.NativeChunkRequest_PUT, datapb.NativeChunkRequest_OWNED_PUT,
		datapb.NativeChunkRequest_PREPARE, datapb.NativeChunkRequest_OWNED_PREPARE,
		datapb.NativeChunkRequest_COMMIT, datapb.NativeChunkRequest_OWNED_COMMIT:
		return "native_put"
	default:
		return "native_control"
	}
}

func (e *ProtoRPCError) Error() string {
	return fmt.Sprintf("protobuf RPC failed: service=%s method=%s status=%d", e.Service, e.Method, e.Status)
}

// CallProto sends one Protobuf RPC request to a ChunkServer's normal RPC
// endpoint and decodes its Protobuf response. It uses the same FRTC frame as
// the C++ TCP RPC client and reuses a bounded persistent connection for the
// target endpoint.
func (c *Client) CallProto(
	ctx context.Context,
	address, service, method string,
	request, response gogoproto.Message,
) error {
	if c == nil {
		return context.Canceled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if service == "" || method == "" || request == nil || response == nil {
		return fmt.Errorf("invalid protobuf RPC call")
	}
	if len(service) > protobufRPCMaxService || len(method) > protobufRPCMaxMethod {
		return fmt.Errorf("protobuf RPC service or method is too long")
	}
	operation := rpcOperation(method)
	objectBytes := rpcObjectBytes(method, request)
	pool, err := c.protoPool(address)
	if err != nil {
		return err
	}
	dialer := net.Dialer{Timeout: c.DialTimeout}
	acquired, err := pool.acquire(ctx, dialer, address)
	c.observeStage(operation, "pool_wait", objectBytes, acquired.wait, err)
	if acquired.dial > 0 {
		c.observeStage(operation, "connect", objectBytes, acquired.dial, err)
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %v", transport.ErrConnect, err)
	}
	conn := acquired.conn
	// No bytes have been written yet: local marshal failures can reuse it.
	reusable := true
	defer func() { pool.release(conn, reusable) }()

	marshalStarted := time.Now()
	// Acquire admission before allocating wire memory. Waiters must not each
	// hold a full encoded object. Bound idle scratch independently of GC.
	var buffer *gogoproto.Buffer
	select {
	case buffer = <-c.wireBuffers:
	default:
	}
	if buffer == nil {
		buffer = gogoproto.NewBuffer(nil)
	}
	buffer.Reset()
	defer func() {
		// Do not retain unusually large general-purpose RPC payloads.
		if cap(buffer.Bytes()) <= 8*1024*1024 {
			buffer.Reset()
			select {
			case c.wireBuffers <- buffer:
			default:
			}
		}
	}()
	err = buffer.Marshal(request)
	body := buffer.Bytes()
	c.observeStage(operation, "request_marshal", objectBytes, time.Since(marshalStarted), err)
	if err != nil {
		return fmt.Errorf("marshal protobuf request: %w", err)
	}
	if len(body) > protobufRPCMaxBody {
		return fmt.Errorf("protobuf RPC request is too large: %d", len(body))
	}

	seq := atomic.AddUint64(&c.sequence, 1)
	setDeadline(conn, ctx, c.RequestTimeout)

	header := make([]byte, protobufRPCHeaderSize)
	binary.BigEndian.PutUint32(header[0:4], protobufRPCMagic)
	binary.BigEndian.PutUint16(header[4:6], protobufRPCVersion)
	binary.BigEndian.PutUint16(header[6:8], 0)
	binary.BigEndian.PutUint64(header[8:16], seq)
	binary.BigEndian.PutUint32(header[16:20], uint32(len(service)))
	binary.BigEndian.PutUint32(header[20:24], uint32(len(method)))
	binary.BigEndian.PutUint32(header[24:28], uint32(len(body)))
	binary.BigEndian.PutUint32(header[28:32], 0)
	requestWriteStarted := time.Now()
	// net.Buffers uses writev for TCP: one frame submission, without copying
	// the large protobuf body into another contiguous buffer.
	frame := net.Buffers{header, []byte(service), []byte(method), body}
	reusable = false
	sent, err := frame.WriteTo(conn)
	var received int64
	if observe := c.observeWire; observe != nil {
		defer func() { observe(wireOperation(method, request), sent, received) }()
	}
	if err != nil {
		c.observeStage(operation, "request_write", objectBytes, time.Since(requestWriteStarted), err)
		return &transport.UnknownOutcomeError{Cause: err}
	}
	c.observeStage(operation, "request_write", objectBytes, time.Since(requestWriteStarted), nil)

	responseReadStarted := time.Now()
	headerBytes, err := io.ReadFull(conn, header)
	received = int64(headerBytes)
	if err != nil {
		if err == io.EOF {
			pool.discardIdle()
		}
		c.observeStage(operation, "response_header_read", objectBytes, time.Since(responseReadStarted), err)
		c.observeStage(operation, "response_read", objectBytes, time.Since(responseReadStarted), err)
		return &transport.UnknownOutcomeError{Cause: err}
	}
	c.observeStage(operation, "response_header_read", objectBytes, time.Since(responseReadStarted), nil)
	flags := binary.BigEndian.Uint16(header[6:8])
	responseSeq := binary.BigEndian.Uint64(header[8:16])
	serviceLen := binary.BigEndian.Uint32(header[16:20])
	methodLen := binary.BigEndian.Uint32(header[20:24])
	responseLen := binary.BigEndian.Uint32(header[24:28])
	status := binary.BigEndian.Uint32(header[28:32])
	if binary.BigEndian.Uint32(header[0:4]) != protobufRPCMagic ||
		binary.BigEndian.Uint16(header[4:6]) != protobufRPCVersion ||
		flags&protobufRPCResponse == 0 || responseSeq != seq ||
		serviceLen != 0 || methodLen != 0 || responseLen > protobufRPCMaxBody {
		return &ProtoRPCError{Service: service, Method: method, Status: status}
	}
	// WriteTo has completed; this request's scratch buffer can now receive
	// the response. It stays leased until protobuf decoding has completed.
	responseBody := buffer.Bytes()
	if uint64(cap(responseBody)) < uint64(responseLen) {
		responseBody = make([]byte, responseLen)
	} else {
		responseBody = responseBody[:responseLen]
	}
	buffer.SetBuf(responseBody)
	bodyReadStarted := time.Now()
	bodyBytes, err := io.ReadFull(conn, responseBody)
	received += int64(bodyBytes)
	if err != nil {
		c.observeStage(operation, "response_body_read", objectBytes, time.Since(bodyReadStarted), err)
		c.observeStage(operation, "response_read", objectBytes, time.Since(responseReadStarted), err)
		return &transport.UnknownOutcomeError{Cause: err}
	}
	c.observeStage(operation, "response_body_read", objectBytes, time.Since(bodyReadStarted), nil)
	c.observeStage(operation, "response_read", objectBytes, time.Since(responseReadStarted), nil)
	// The complete response frame has been consumed, so application-level
	// errors can still reuse the connection. Framing or I/O errors leave it
	// non-reusable and release() closes it.
	reusable = true
	if status != 0 {
		return &ProtoRPCError{Service: service, Method: method, Status: status}
	}
	unmarshalStarted := time.Now()
	if err := gogoproto.Unmarshal(responseBody, response); err != nil {
		c.observeStage(operation, "response_unmarshal", objectBytes, time.Since(unmarshalStarted), err)
		return fmt.Errorf("unmarshal protobuf response: %w", err)
	}
	c.observeStage(operation, "response_unmarshal", objectBytes, time.Since(unmarshalStarted), nil)
	return nil
}

func setDeadline(conn net.Conn, ctx context.Context, requestTimeout time.Duration) {
	if conn == nil {
		return
	}

	// RequestTimeout is a per-RPC bound.  The caller's context may have a
	// longer lifetime (for example, a workload or filesystem operation), but
	// that must not allow one data request to remain blocked for the lifetime
	// of the outer operation.  Use the earliest deadline from both contracts.
	deadline, hasDeadline := ctx.Deadline()
	if requestTimeout > 0 {
		requestDeadline := time.Now().Add(requestTimeout)
		if !hasDeadline || requestDeadline.Before(deadline) {
			deadline = requestDeadline
			hasDeadline = true
		}
	}
	if hasDeadline {
		_ = conn.SetDeadline(deadline)
	}
}
