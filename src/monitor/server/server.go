/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package server

import (
	"context"
	"fmt"
	"monitor/observability"
	msg "monitor/transport/protocol/generated"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/metadata"
)

var tracer = otel.Tracer("omnistore/monitor")

// RequestHandler contains the Monitor business logic. The transport package
// owns only the gRPC lifecycle and does not know about placement or etcd.
type RequestHandler func(context.Context, *msg.Request) (*msg.Response, error)

type monitorService struct {
	msg.UnimplementedMonitorServiceServer
	handler RequestHandler
}

// NewMonitorService creates the transport-facing service implementation while
// keeping Monitor business handling inside the server package.
func NewMonitorService(handler RequestHandler) msg.MonitorServiceServer {
	return &monitorService{handler: handler}
}

func (s *monitorService) Handle(ctx context.Context, request *msg.Request) (*msg.Response, error) {
	ctx = incomingTraceContext(ctx)
	operation := requestOperation(request)
	traceCtx, span := tracer.Start(ctx, "monitor."+operation)
	span.SetAttributes(attribute.String("omnistore.operation", operation))
	traceCtx = observability.WithRequestContext(traceCtx, monitorMetrics, operation)
	finish := monitorMetrics.TrackRequest(operation)
	stageFinish := monitorMetrics.TrackStage(operation, "handler")
	if s.handler == nil {
		err := fmt.Errorf("monitor request handler is not configured")
		finish(err)
		stageFinish(err)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.End()
		return nil, err
	}
	response, err := s.handler(traceCtx, request)
	finish(err)
	stageFinish(err)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
	return response, err
}

// requestOperation converts the protobuf oneof into a bounded metric and
// span name. Request fields must never be used as metric labels.
func requestOperation(request *msg.Request) string {
	if request == nil || request.Union == nil {
		return "unknown"
	}
	switch request.Union.(type) {
	case *msg.Request_CreatePoolRequest:
		return "create_pool"
	case *msg.Request_DeletePoolRequest:
		return "delete_pool"
	case *msg.Request_ListPoolsRequest:
		return "list_pools"
	case *msg.Request_ApplyIdRequest:
		return "apply_id"
	case *msg.Request_BootRequest:
		return "boot"
	case *msg.Request_LeaderBeElectedRequest:
		return "leader_elected"
	case *msg.Request_PgMemberChangeFinishRequest:
		return "pg_member_change_finish"
	case *msg.Request_OsdStopRequest:
		return "osd_stop"
	case *msg.Request_HeartbeatRequest:
		return "heartbeat"
	case *msg.Request_GetClusterMapRequest:
		return "get_cluster_map"
	case *msg.Request_GetPgmapRequest:
		return "get_pg_map"
	case *msg.Request_GetOsdmapRequest:
		return "get_osd_map"
	case *msg.Request_OsdOutRequest:
		return "osd_out"
	case *msg.Request_OsdInRequest:
		return "osd_in"
	case *msg.Request_NoReblanceRequest:
		return "no_rebalance"
	case *msg.Request_NoOutRequest:
		return "no_out"
	case *msg.Request_GetClusterStatusRequest:
		return "get_cluster_status"
	case *msg.Request_DataStatisticsRequest:
		return "data_statistics"
	case *msg.Request_OsdConfigRequest:
		return "osd_config"
	case *msg.Request_PgOsdInfoRequest:
		return "pg_osd_info"
	case *msg.Request_ImmutableDecisionQuery:
		return "immutable_decision_query"
	default:
		return "unknown"
	}
}

func incomingTraceContext(ctx context.Context) context.Context {
	incoming, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, metadataCarrier(incoming))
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
