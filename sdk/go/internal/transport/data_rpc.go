package transport

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/gogo/protobuf/proto"
)

type Backend interface {
	CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error
	Close() error
}

type PayloadLease interface {
	Bytes() []byte
	Close()
}

type PayloadReceiver interface {
	AcceptPayload(PayloadLease) error
}

type SharedPayloadReceiver interface {
	PayloadReceiver
	SharedPayloadSlot() bool
	MarkPayloadSlotUnavailable()
}

type PreparedPayload interface {
	CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error
	Close()
}

type WritablePayload interface {
	PreparedPayload
	Bytes() []byte
	Seal(uint32) bool
}

type payloadAllocator interface {
	AcquirePayload(uint32, bool) (WritablePayload, error)
}

type PayloadPoolUsage struct {
	Capacity, Free, Peak, Reads, Writes uint32
	ReadFailures, WriteFailures         uint64
}

type PayloadPoolReporter interface {
	PayloadPoolUsage() PayloadPoolUsage
}

type payloadPreparer interface {
	PreparePayload(data []byte) PreparedPayload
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
var ErrUnknownOutcome = errors.New("data request outcome unknown")
var ErrNoEndpoint = errors.New("no compatible data endpoint")

type UnknownOutcomeError struct {
	Cause error
}

func (err *UnknownOutcomeError) Error() string {
	return ErrUnknownOutcome.Error() + ": " + err.Cause.Error()
}

func (err *UnknownOutcomeError) Is(target error) bool {
	return target == ErrUnknownOutcome
}

func (err *UnknownOutcomeError) Unwrap() error { return err.Cause }

type DataRPC struct {
	tcp      Backend
	rdma     Backend
	healthMu sync.Mutex
	retryAt  map[Endpoint]time.Time
}

const endpointCooldown = time.Second

func NewDataRPC(tcp, rdma Backend) *DataRPC {
	return &DataRPC{tcp: tcp, rdma: rdma, retryAt: make(map[Endpoint]time.Time)}
}

func (d *DataRPC) PayloadPoolCapacity() uint32 {
	if pool, ok := d.rdma.(PayloadPoolReporter); ok {
		return pool.PayloadPoolUsage().Capacity
	}
	return 0
}

func (d *DataRPC) Supports(endpoints []Endpoint) bool {
	for _, endpoint := range endpoints {
		if (endpoint.Transport == TCP && d.tcp != nil) || (endpoint.Transport == RDMA && d.rdma != nil) {
			return true
		}
	}
	return false
}

func (d *DataRPC) PreparePayload(data []byte) PreparedPayload {
	if backend, ok := d.rdma.(payloadPreparer); ok && len(data) != 0 {
		return backend.PreparePayload(data)
	}
	return nil
}

func (d *DataRPC) AcquirePayload(size uint32, shared bool) (WritablePayload, error) {
	backend, ok := d.rdma.(payloadAllocator)
	if !ok {
		return nil, ErrNoEndpoint
	}
	return backend.AcquirePayload(size, shared)
}

func (d *DataRPC) CallProto(ctx context.Context, endpoints []Endpoint, service, method string, request, response proto.Message) error {
	return d.CallWithPayload(ctx, endpoints, service, method, request, response, nil, nil)
}

func (d *DataRPC) CallWithPayload(ctx context.Context, endpoints []Endpoint, service, method string,
	request, response proto.Message, prepared PreparedPayload, fallback func() proto.Message) error {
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
			if d.coolingDown(endpoint, time.Now()) {
				connectErr = ErrConnect
				continue
			}
			address := net.JoinHostPort(endpoint.Address, strconv.Itoa(int(endpoint.Port)))
			var err error
			if kind == RDMA && prepared != nil {
				err = prepared.CallProto(ctx, address, service, method, request, response)
			} else {
				input := request
				if fallback != nil {
					input = fallback()
				}
				err = backend.CallProto(ctx, address, service, method, input, response)
			}
			if err == nil {
				if receiver, ok := response.(interface{ SetReplyTransport(Transport) }); ok {
					receiver.SetReplyTransport(kind)
				}
				return nil
			}
			if !errors.Is(err, ErrConnect) || ctx.Err() != nil {
				return err
			}
			d.recordConnectFailure(endpoint, time.Now())
			connectErr = err
		}
	}
	if connectErr != nil {
		return connectErr
	}
	return ErrNoEndpoint
}

func (d *DataRPC) coolingDown(endpoint Endpoint, now time.Time) bool {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	until, exists := d.retryAt[endpoint]
	if !exists {
		return false
	}
	if now.Before(until) {
		return true
	}
	delete(d.retryAt, endpoint)
	return false
}

func (d *DataRPC) recordConnectFailure(endpoint Endpoint, now time.Time) {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	for previous, until := range d.retryAt {
		if !now.Before(until) {
			delete(d.retryAt, previous)
		}
	}
	if len(d.retryAt) < 1024 {
		d.retryAt[endpoint] = now.Add(endpointCooldown)
	}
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
