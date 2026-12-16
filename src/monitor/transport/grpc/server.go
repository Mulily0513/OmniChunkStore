/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package monitorgrpc

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"monitor/observability"
	msg "monitor/transport/protocol/generated"
	"net"
	"sync"

	grpcgo "google.golang.org/grpc"
)

// Start starts the Monitor gRPC endpoint and owns its network lifecycle.
// Business request handling is supplied by service and remains outside this
// transport package.
func Start(ctx context.Context, address string, service msg.MonitorServiceServer) {
	if service == nil {
		observability.Error(ctx, "cannot start Monitor gRPC server without a service")
		return
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		observability.Error(ctx, "error starting Monitor gRPC server: ", err)
		return
	}

	var admission sync.Mutex
	var handlers sync.WaitGroup
	accepting := true
	grpcServer := grpcgo.NewServer(grpcgo.UnaryInterceptor(
		func(requestCtx context.Context, request interface{}, _ *grpcgo.UnaryServerInfo, handler grpcgo.UnaryHandler) (interface{}, error) {
			admission.Lock()
			if !accepting || ctx.Err() != nil {
				admission.Unlock()
				return nil, status.Error(codes.Unavailable, "Monitor leadership ended")
			}
			handlers.Add(1)
			admission.Unlock()
			defer handlers.Done()
			return handler(requestCtx, request)
		},
	))
	msg.RegisterMonitorServiceServer(grpcServer, service)

	stop := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-ctx.Done():
		case <-stop:
		}
		admission.Lock()
		accepting = false
		admission.Unlock()
		grpcServer.Stop()
		handlers.Wait()
	}()

	observability.Info(ctx, "Monitor gRPC server started. Listening on ", address)
	if err := grpcServer.Serve(listener); err != nil && ctx.Err() == nil {
		observability.Error(ctx, "Monitor gRPC server stopped with error: ", err)
	}
	close(stop)
	<-stopped
	observability.Info(ctx, "Monitor gRPC server stopped")
}
