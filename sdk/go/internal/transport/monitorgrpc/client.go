// Package monitorgrpc contains the Monitor control-plane gRPC transport.
package monitorgrpc

import (
	"context"
	"fmt"
	"time"

	monitorpb "omnistorage/sdk/go/internal/protocol/monitorpb"

	"go.opentelemetry.io/otel/propagation"
	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// Client performs unary Monitor RPCs. A call owns a short-lived channel for
// now; the control plane is low volume, and this keeps failover across the
// configured Monitor endpoints deterministic while the cluster-map cache is
// still intentionally simple.
type Client struct {
	DialTimeout    time.Duration
	RequestTimeout time.Duration
}

func New(dialTimeout, requestTimeout time.Duration) *Client {
	return &Client{DialTimeout: dialTimeout, RequestTimeout: requestTimeout}
}

func (c *Client) Call(ctx context.Context, address string, request *monitorpb.Request) (*monitorpb.Response, error) {
	if c == nil || request == nil {
		return nil, fmt.Errorf("Monitor gRPC client is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	dialCtx := ctx
	if c.DialTimeout > 0 {
		var cancel context.CancelFunc
		dialCtx, cancel = context.WithTimeout(ctx, c.DialTimeout)
		defer cancel()
	}
	conn, err := grpcgo.DialContext(dialCtx, address, grpcgo.WithInsecure(), grpcgo.WithBlock())
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	callCtx := ctx
	if c.RequestTimeout > 0 {
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(ctx, c.RequestTimeout)
		defer cancel()
	}
	return monitorpb.NewMonitorServiceClient(conn).Handle(withTraceMetadata(callCtx), request)
}

type metadataCarrier metadata.MD

func (c metadataCarrier) Get(key string) string {
	values := metadata.MD(c).Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (c metadataCarrier) Set(key, value string) {
	metadata.MD(c).Set(key, value)
}

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}

func withTraceMetadata(ctx context.Context) context.Context {
	metadataValues, ok := metadata.FromOutgoingContext(ctx)
	if ok {
		metadataValues = metadataValues.Copy()
	} else {
		metadataValues = metadata.New(nil)
	}
	propagation.TraceContext{}.Inject(ctx, metadataCarrier(metadataValues))
	return metadata.NewOutgoingContext(ctx, metadataValues)
}
