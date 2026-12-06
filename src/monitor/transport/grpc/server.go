/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package monitorgrpc

import (
	"context"
	"monitor/observability"
	msg "monitor/transport/protocol/generated"
	"net"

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

	grpcServer := grpcgo.NewServer()
	msg.RegisterMonitorServiceServer(grpcServer, service)

	go func() {
		<-ctx.Done()
		grpcServer.GracefulStop()
	}()

	observability.Info(ctx, "Monitor gRPC server started. Listening on ", address)
	if err := grpcServer.Serve(listener); err != nil && ctx.Err() == nil {
		observability.Error(ctx, "Monitor gRPC server stopped with error: ", err)
	}
	observability.Info(ctx, "Monitor gRPC server stopped")
}
