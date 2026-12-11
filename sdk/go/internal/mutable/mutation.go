package mutable

import (
	"context"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

const dataService = "osd.rpc_service_osd"

func Write(ctx context.Context, data *transport.DataRPC, target routing.Target, object string,
	offset uint32, payload []byte, traceparent string) (int32, error) {
	request := &datapb.WriteRequest{
		PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object),
		Offset: uint64(offset), Data: payload, Traceparent: traceparent,
	}
	reply := &datapb.WriteReply{}
	err := data.CallProto(ctx, target.Endpoints, dataService, "process_write", request, reply)
	return reply.GetState(), err
}

func Delete(ctx context.Context, data *transport.DataRPC, target routing.Target, object, traceparent string) (int32, error) {
	request := &datapb.DeleteRequest{
		PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object), Traceparent: traceparent,
	}
	reply := &datapb.DeleteReply{}
	err := data.CallProto(ctx, target.Endpoints, dataService, "process_delete", request, reply)
	return reply.GetState(), err
}
