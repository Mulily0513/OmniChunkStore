package datatcp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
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

func newProtoConnPool() *protoConnPool {
	return &protoConnPool{tokens: make(chan struct{}, protoConnectionPoolSize)}
}

func (p *protoConnPool) acquire(ctx context.Context, dialer net.Dialer, address string) (net.Conn, error) {
	select {
	case p.tokens <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		<-p.tokens
		return nil, errClientClosed
	}
	if n := len(p.idle); n > 0 {
		conn := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return conn, nil
	}
	p.mu.Unlock()

	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		<-p.tokens
		return nil, err
	}
	return conn, nil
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

	poolsMu    sync.Mutex
	protoPools map[string]*protoConnPool
	closed     bool
}

func New(dialTimeout, requestTimeout time.Duration) *Client {
	return &Client{
		DialTimeout:    dialTimeout,
		RequestTimeout: requestTimeout,
		protoPools:     make(map[string]*protoConnPool),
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
		pool = newProtoConnPool()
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
