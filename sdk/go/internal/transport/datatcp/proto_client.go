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
	marshalStarted := time.Now()
	body, err := gogoproto.Marshal(request)
	c.observeStage("request_marshal", time.Since(marshalStarted), err)
	if err != nil {
		return fmt.Errorf("marshal protobuf request: %w", err)
	}
	if len(body) > protobufRPCMaxBody {
		return fmt.Errorf("protobuf RPC request is too large: %d", len(body))
	}

	pool, err := c.protoPool(address)
	if err != nil {
		return err
	}
	dialer := net.Dialer{Timeout: c.DialTimeout}
	acquired, err := pool.acquire(ctx, dialer, address)
	c.observeStage("pool_wait", acquired.wait, err)
	if acquired.dial > 0 {
		c.observeStage("connect", acquired.dial, err)
	}
	if err != nil {
		return err
	}
	conn := acquired.conn
	reusable := false
	defer func() { pool.release(conn, reusable) }()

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
	if err := writeFull(conn, header); err != nil {
		c.observeStage("request_write", time.Since(requestWriteStarted), err)
		return err
	}
	if err := writeFull(conn, []byte(service)); err != nil {
		c.observeStage("request_write", time.Since(requestWriteStarted), err)
		return err
	}
	if err := writeFull(conn, []byte(method)); err != nil {
		c.observeStage("request_write", time.Since(requestWriteStarted), err)
		return err
	}
	if err := writeFull(conn, body); err != nil {
		c.observeStage("request_write", time.Since(requestWriteStarted), err)
		return err
	}
	c.observeStage("request_write", time.Since(requestWriteStarted), nil)

	responseReadStarted := time.Now()
	if _, err := io.ReadFull(conn, header); err != nil {
		c.observeStage("response_read", time.Since(responseReadStarted), err)
		return err
	}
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
	responseBody := make([]byte, responseLen)
	if _, err := io.ReadFull(conn, responseBody); err != nil {
		c.observeStage("response_read", time.Since(responseReadStarted), err)
		return err
	}
	c.observeStage("response_read", time.Since(responseReadStarted), nil)
	// The complete response frame has been consumed, so application-level
	// errors can still reuse the connection. Framing or I/O errors leave it
	// non-reusable and release() closes it.
	reusable = true
	if status != 0 {
		return &ProtoRPCError{Service: service, Method: method, Status: status}
	}
	unmarshalStarted := time.Now()
	if err := gogoproto.Unmarshal(responseBody, response); err != nil {
		c.observeStage("response_unmarshal", time.Since(unmarshalStarted), err)
		return fmt.Errorf("unmarshal protobuf response: %w", err)
	}
	c.observeStage("response_unmarshal", time.Since(unmarshalStarted), nil)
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
