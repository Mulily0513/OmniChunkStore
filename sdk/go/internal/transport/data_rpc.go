package transport

import (
	"context"
	"errors"
	"net"
	"strconv"

	"github.com/gogo/protobuf/proto"
)

type Backend interface {
	CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error
	Close() error
}

type Transport string

const (
	TCP  Transport = "tcp"
	RDMA Transport = "rdma"
)

type Endpoint struct {
	Transport Transport
	Address   string
	Port      uint16
}

var ErrConnect = errors.New("data transport connection failed before request submission")
var ErrNoEndpoint = errors.New("no compatible data endpoint")

type DataRPC struct {
	tcp  Backend
	rdma Backend
}

func NewDataRPC(tcp, rdma Backend) *DataRPC {
	return &DataRPC{tcp: tcp, rdma: rdma}
}

func (d *DataRPC) Supports(endpoints []Endpoint) bool {
	for _, endpoint := range endpoints {
		if (endpoint.Transport == TCP && d.tcp != nil) || (endpoint.Transport == RDMA && d.rdma != nil) {
			return true
		}
	}
	return false
}

func (d *DataRPC) CallProto(ctx context.Context, endpoints []Endpoint, service, method string, request, response proto.Message) error {
	var connectErr error
	for _, kind := range []Transport{RDMA, TCP} {
		backend := d.rdma
		if kind == TCP {
			backend = d.tcp
		}
		if backend == nil {
			continue
		}
		for _, endpoint := range endpoints {
			if endpoint.Transport != kind || endpoint.Address == "" || endpoint.Port == 0 {
				continue
			}
			address := net.JoinHostPort(endpoint.Address, strconv.Itoa(int(endpoint.Port)))
			err := backend.CallProto(ctx, address, service, method, request, response)
			if kind != RDMA || !errors.Is(err, ErrConnect) || ctx.Err() != nil {
				return err
			}
			connectErr = err
		}
	}
	if connectErr != nil {
		return connectErr
	}
	return ErrNoEndpoint
}

func (d *DataRPC) Close() error {
	var first error
	if d.tcp != nil {
		first = d.tcp.Close()
	}
	if d.rdma != nil {
		if err := d.rdma.Close(); first == nil {
			first = err
		}
	}
	return first
}
