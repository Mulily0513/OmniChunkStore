package mutable

import (
	"context"
	"errors"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

const dataService = "osd.rpc_service_osd"

func Write(ctx context.Context, data *transport.DataRPC, target routing.Target, object string,
	offset uint32, payload []byte, traceparent string) (*datapb.WriteReply, error) {
	request := &datapb.WriteRequest{
		PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object),
		Offset: uint64(offset), Data: payload, Traceparent: traceparent,
	}
	reply := &datapb.WriteReply{}
	err := data.CallProto(ctx, target.Endpoints, dataService, "process_write", request, reply)
	return reply, err
}

func Delete(ctx context.Context, data *transport.DataRPC, target routing.Target, object, traceparent string) (*datapb.DeleteReply, error) {
	request := &datapb.DeleteRequest{
		PoolId: target.PoolID, PgId: target.PGID, ObjectName: []byte(object), Traceparent: traceparent,
	}
	reply := &datapb.DeleteReply{}
	err := data.CallProto(ctx, target.Endpoints, dataService, "process_delete", request, reply)
	return reply, err
}

func MutationError(err error, notAdmitted bool, hint *datapb.LeaderHint) error {
	var wire *status.StatusError
	if !notAdmitted && (transport.ShouldRetry(err) ||
		(errors.As(err, &wire) && wire.Status == status.StatusInternalError)) {
		return &transport.UnknownOutcomeError{Cause: err}
	}
	if err != nil && notAdmitted && hint != nil {
		return &routing.LeaderError{Hint: routing.LeaderHint{OSDID: hint.GetOsdId(), Term: hint.GetTerm()}, Err: err}
	}
	return err
}
