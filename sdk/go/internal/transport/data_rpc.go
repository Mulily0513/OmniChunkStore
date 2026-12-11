package transport

import (
	"context"

	"github.com/gogo/protobuf/proto"
)

type DataRPC interface {
	CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error
	Close() error
}
