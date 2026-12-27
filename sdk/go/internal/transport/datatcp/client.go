package datatcp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	gogoproto "github.com/gogo/protobuf/proto"
)

const protoConnectionPoolSize = 4

var errClientClosed = errors.New("tcp client is closed")

// protoConnPool keeps a bounded set of persistent connections to one
// ChunkServer endpoint. A token is held for the whole request, so a connection
// is never read concurrently by two callers. Failed connections are closed
// instead of being returned to the idle pool; the SDK retry layer can then
// establish a replacement connection.
type protoConnPool struct {
	tokens chan struct{}

	mu     sync.Mutex
	idle   []net.Conn
	closed bool
}

type acquireResult struct {
	conn net.Conn
	wait time.Duration
	dial time.Duration
}

func newProtoConnPool(size int) *protoConnPool {
	return &protoConnPool{tokens: make(chan struct{}, size)}
}

func (p *protoConnPool) acquire(ctx context.Context, dialer net.Dialer, address string) (acquireResult, error) {
	waitStarted := time.Now()
	select {
	case p.tokens <- struct{}{}:
	case <-ctx.Done():
		return acquireResult{wait: time.Since(waitStarted)}, ctx.Err()
	}
	wait := time.Since(waitStarted)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		<-p.tokens
		return acquireResult{wait: wait}, errClientClosed
	}
	if n := len(p.idle); n > 0 {
		conn := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return acquireResult{conn: conn, wait: wait}, nil
	}
	p.mu.Unlock()

	dialStarted := time.Now()
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		<-p.tokens
		return acquireResult{wait: wait, dial: time.Since(dialStarted)}, err
	}
	return acquireResult{conn: conn, wait: wait, dial: time.Since(dialStarted)}, nil
}

func (p *protoConnPool) release(conn net.Conn, reusable bool) {
	if conn != nil && reusable {
		p.mu.Lock()
		if !p.closed {
			p.idle = append(p.idle, conn)
			conn = nil
		}
		p.mu.Unlock()
	}
	if conn != nil {
		_ = conn.Close()
	}
	<-p.tokens
}

func (p *protoConnPool) discardIdle() {
	p.mu.Lock()
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, conn := range idle {
		_ = conn.Close()
	}
}

func (p *protoConnPool) close() {
	p.mu.Lock()
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, conn := range idle {
		_ = conn.Close()
	}
}

// Client is the synchronous TCP transport used by the Go SDK. Protobuf RPC
// requests use a bounded persistent connection pool per ChunkServer endpoint.
type Client struct {
	DialTimeout    time.Duration
	RequestTimeout time.Duration
	sequence       uint64

	poolsMu     sync.Mutex
	protoPools  map[string]*protoConnPool
	closed      bool
	poolSize    int
	observe     StageObserver
	observeWire func(operation string, sent, received int64)
	wireBuffers chan *gogoproto.Buffer
}

// StageObserver receives bounded transport-stage timings. The SDK wires this
// to its optional Prometheus registry; the transport package stays independent
// of the SDK's metric implementation.
type StageObserver func(operation, stage string, objectBytes uint64, elapsed time.Duration, err error)

func New(dialTimeout, requestTimeout time.Duration, poolSize int) *Client {
	if poolSize <= 0 {
		poolSize = protoConnectionPoolSize
	}
	return &Client{
		DialTimeout:    dialTimeout,
		RequestTimeout: requestTimeout,
		protoPools:     make(map[string]*protoConnPool),
		poolSize:       poolSize,
		wireBuffers:    make(chan *gogoproto.Buffer, poolSize),
	}
}

// SetStageObserver installs the optional transport-stage observer. It is safe
// to set it immediately after New, before the client is shared with callers.
func (c *Client) SetStageObserver(observer StageObserver) {
	if c != nil {
		c.observe = observer
	}
}

func (c *Client) SetWireObserver(observer func(operation string, sent, received int64)) {
	c.observeWire = observer
}

func (c *Client) observeStage(operation, stage string, objectBytes uint64, elapsed time.Duration, err error) {
	if c != nil && c.observe != nil {
		c.observe(operation, stage, objectBytes, elapsed, err)
	}
}

func (c *Client) protoPool(address string) (*protoConnPool, error) {
	c.poolsMu.Lock()
	defer c.poolsMu.Unlock()
	if c.closed {
		return nil, errClientClosed
	}
	if c.protoPools == nil {
		c.protoPools = make(map[string]*protoConnPool)
	}
	pool := c.protoPools[address]
	if pool == nil {
		pool = newProtoConnPool(c.poolSize)
		c.protoPools[address] = pool
	}
	return pool, nil
}

// Close releases idle persistent data-plane connections. In-flight calls are
// allowed to finish; their connections are closed when they are released.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.poolsMu.Lock()
	if c.closed {
		c.poolsMu.Unlock()
		return nil
	}
	c.closed = true
	pools := make([]*protoConnPool, 0, len(c.protoPools))
	for _, pool := range c.protoPools {
		pools = append(pools, pool)
	}
	c.protoPools = make(map[string]*protoConnPool)
	c.poolsMu.Unlock()
	for _, pool := range pools {
		pool.close()
	}
	return nil
}

func writeFull(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("short TCP write")
		}
		data = data[n:]
	}
	return nil
}
