//go:build omnistore_rdma && cgo && linux
// +build omnistore_rdma,cgo,linux

package datardma

/*
#cgo CFLAGS: -I${SRCDIR}/../../../../../src/chunkserver
#cgo LDFLAGS: -lomnistore_rdma_native
#include <stdlib.h>
#include "transport/rdma/native_client.h"
*/
import "C"

import (
	"context"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/gogo/protobuf/proto"
	wirestatus "omnistorage/sdk/go/internal/status"
	"omnistorage/sdk/go/internal/transport"
)

type backend struct {
	client  *C.omni_rdma_client
	timeout time.Duration
	mu      sync.Mutex
	active  sync.WaitGroup
	count   int
	closing bool
	closed  chan struct{}
}

func New(timeout time.Duration) (transport.Backend, error) {
	return NewWithSlots(timeout, 8)
}

func NewWithSlots(timeout time.Duration, slots int) (transport.Backend, error) {
	var client *C.omni_rdma_client
	if result := C.omni_rdma_create_with_slots(&client, C.uint(slots)); result != C.OMNI_RDMA_OK {
		if result == C.OMNI_RDMA_UNAVAILABLE {
			return nil, ErrUnavailable
		}
		return nil, fmt.Errorf("native RDMA initialization failed: status %d", int(result))
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &backend{client: client, timeout: timeout, closed: make(chan struct{})}, nil
}

func (b *backend) PayloadPoolUsage() transport.PayloadPoolUsage {
	b.mu.Lock()
	defer b.mu.Unlock()
	var snapshot C.omni_rdma_pool_usage
	if b.closing || C.omni_rdma_get_pool_usage(b.client, &snapshot) != C.OMNI_RDMA_OK {
		return transport.PayloadPoolUsage{}
	}
	return transport.PayloadPoolUsage{
		Capacity: uint32(snapshot.capacity), Free: uint32(snapshot.free_slots), Peak: uint32(snapshot.peak),
		Reads: uint32(snapshot.reads), Writes: uint32(snapshot.writes),
		ReadFailures: uint64(snapshot.read_failures), WriteFailures: uint64(snapshot.write_failures),
	}
}

type preparedPayload struct {
	backend *backend
	mu      sync.Mutex
	payload *C.omni_rdma_payload
	refs    int
	closed  bool
}

func (b *backend) PreparePayload(data []byte) transport.PreparedPayload {
	if len(data) == 0 {
		return nil
	}
	payload, err := b.acquirePayload(uint32(len(data)), data, false)
	if err != nil {
		return nil
	}
	return payload
}

func (b *backend) AcquirePayload(size uint32, shared bool) (transport.WritablePayload, error) {
	payload, err := b.acquirePayload(size, nil, shared)
	if err != nil {
		return nil, err
	}
	return payload, nil
}

func (b *backend) acquirePayload(size uint32, data []byte, shared bool) (*preparedPayload, error) {
	b.mu.Lock()
	if b.closing {
		b.mu.Unlock()
		return nil, ErrUnavailable
	}
	b.active.Add(1)
	b.mu.Unlock()
	defer b.active.Done()
	var payload *C.omni_rdma_payload
	var status C.int
	if shared {
		status = C.omni_rdma_alloc_shared_payload(b.client, C.size_t(size), &payload)
	} else if data == nil {
		status = C.omni_rdma_alloc_payload(b.client, C.size_t(size), &payload)
	} else {
		status = C.omni_rdma_copy_payload(b.client, unsafe.Pointer(&data[0]), C.size_t(size), &payload)
	}
	if status != C.OMNI_RDMA_OK {
		return nil, ErrUnavailable
	}
	return &preparedPayload{backend: b, payload: payload, refs: 1}, nil
}

func (p *preparedPayload) Bytes() []byte {
	var size C.size_t
	C.omni_rdma_payload_data(p.payload, &size)
	return unsafe.Slice((*byte)(C.omni_rdma_writable_payload(p.payload)), int(size))
}

func (p *preparedPayload) Seal(size uint32) bool {
	return C.omni_rdma_shrink_payload(p.payload, C.size_t(size)) == C.OMNI_RDMA_OK
}

func (p *preparedPayload) release() {
	p.refs--
	if p.refs == 0 {
		C.omni_rdma_release_payload(p.payload)
		p.payload = nil
	}
}

func (p *preparedPayload) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		p.release()
	}
}

func (p *preparedPayload) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	return p.backend.callProto(ctx, address, service, method, request, response, p)
}

type replyPayload struct {
	ref *C.omni_rdma_payload
}

func (p *replyPayload) Bytes() []byte {
	var size C.size_t
	data := C.omni_rdma_payload_data(p.ref, &size)
	return unsafe.Slice((*byte)(data), int(size))
}

func (p *replyPayload) Close() {
	C.omni_rdma_release_payload(p.ref)
	p.ref = nil
}

type callResult struct {
	data            []byte
	payload         *replyPayload
	err             error
	slotUnavailable bool
}

func awaitCall(ctx context.Context, completed <-chan callResult, handedOff, drained <-chan struct{}) callResult {
	select {
	case result := <-completed:
		return result
	case <-ctx.Done():
		if drained != nil {
			<-drained
		}
		err := ctx.Err()
		select {
		case <-handedOff:
			err = &transport.UnknownOutcomeError{Cause: err}
		default:
		}
		return callResult{err: err}
	}
}

func (b *backend) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
	return b.callProto(ctx, address, service, method, request, response, nil)
}

func (b *backend) callProto(ctx context.Context, address, service, method string, request, response proto.Message, prepared *preparedPayload) error {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 || host == "" || strings.ContainsRune(host+service+method, 0) {
		return fmt.Errorf("invalid RDMA RPC endpoint or method")
	}
	b.mu.Lock()
	if b.closing || b.count >= 128 {
		b.mu.Unlock()
		return ErrNotSent
	}
	var external *C.omni_rdma_payload
	if prepared != nil {
		prepared.mu.Lock()
		if prepared.closed {
			prepared.mu.Unlock()
			b.mu.Unlock()
			return ErrNotSent
		}
		external = prepared.payload
		prepared.refs++
		prepared.mu.Unlock()
	}
	b.count++
	b.active.Add(1)
	b.mu.Unlock()
	finish := func() {
		if prepared != nil {
			prepared.mu.Lock()
			prepared.release()
			prepared.mu.Unlock()
		}
		b.mu.Lock()
		b.count--
		b.mu.Unlock()
		b.active.Done()
	}
	payload, err := proto.Marshal(request)
	if err != nil {
		finish()
		return err
	}
	receiver, zeroCopy := response.(transport.PayloadReceiver)
	shared, _ := receiver.(transport.SharedPayloadReceiver)
	sharedReply := shared != nil && shared.SharedPayloadSlot()
	completed := make(chan callResult)
	handedOff := make(chan struct{})
	var drained chan struct{}
	if waiter, ok := receiver.(interface{ DrainCanceledCompletion() bool }); ok && waiter.DrainCanceledCompletion() {
		drained = make(chan struct{})
	}
	go func() {
		if drained != nil {
			defer close(drained)
		}
		defer finish()
		deadline, _ := ctx.Deadline()
		remaining := time.Until(deadline)
		if err := ctx.Err(); err != nil {
			return
		}
		if remaining <= 0 {
			<-ctx.Done()
			return
		}
		millis := uint32(math.Min(math.Ceil(float64(remaining)/float64(time.Millisecond)), math.MaxUint32))
		close(handedOff)
		if ctx.Err() != nil {
			return
		}
		result := b.call(host, uint16(port), service, method, payload, external, millis, zeroCopy, sharedReply)
		select {
		case completed <- result:
		case <-ctx.Done():
			if result.payload != nil {
				result.payload.Close()
			}
		}
	}()
	result := awaitCall(ctx, completed, handedOff, drained)
	if result.err != nil {
		return result.err
	}
	if err := proto.Unmarshal(result.data, response); err != nil {
		if result.payload != nil {
			result.payload.Close()
		}
		return &transport.UnknownOutcomeError{Cause: err}
	}
	if result.payload != nil {
		if err := receiver.AcceptPayload(result.payload); err != nil {
			result.payload.Close()
			return err
		}
	}
	if sharedReply && result.slotUnavailable {
		shared.MarkPayloadSlotUnavailable()
	}
	return nil
}

func (b *backend) call(host string, port uint16, service, method string, payload []byte, external *C.omni_rdma_payload, millis uint32, zeroCopy, sharedReply bool) callResult {
	nativeHost, nativeService, nativeMethod := C.CString(host), C.CString(service), C.CString(method)
	defer C.free(unsafe.Pointer(nativeHost))
	defer C.free(unsafe.Pointer(nativeService))
	defer C.free(unsafe.Pointer(nativeMethod))
	var input unsafe.Pointer
	if len(payload) != 0 {
		input = unsafe.Pointer(&payload[0])
	}
	var output unsafe.Pointer
	var size C.size_t
	var lease *C.omni_rdma_payload
	var leaseOut **C.omni_rdma_payload
	if zeroCopy {
		leaseOut = &lease
	}
	var status C.int
	var slotUnavailable C.int
	if sharedReply {
		status = C.omni_rdma_call_with_shared_reply(b.client, nativeHost, C.uint16_t(port), nativeService, nativeMethod,
			input, C.size_t(len(payload)), C.uint32_t(millis), &output, &size, leaseOut, &slotUnavailable)
	} else {
		status = C.omni_rdma_call_with_payload(b.client, nativeHost, C.uint16_t(port), nativeService, nativeMethod,
			input, C.size_t(len(payload)), external, C.uint32_t(millis), &output, &size, leaseOut)
	}
	defer C.omni_rdma_free(output)
	switch status {
	case C.OMNI_RDMA_OK:
		if size > math.MaxInt32 {
			C.omni_rdma_release_payload(lease)
			return callResult{err: ErrUnknown}
		}
		result := callResult{data: C.GoBytes(output, C.int(size)), slotUnavailable: slotUnavailable != 0}
		if lease != nil {
			result.payload = &replyPayload{ref: lease}
		}
		return result
	case C.OMNI_RDMA_NOT_SENT:
		return callResult{err: ErrNotSent}
	case C.OMNI_RDMA_CONNECT_FAILED:
		return callResult{err: transport.ErrConnect}
	case C.OMNI_RDMA_UNSUPPORTED:
		return callResult{err: wirestatus.ErrUnsupported}
	case C.OMNI_RDMA_UNAVAILABLE:
		return callResult{err: ErrUnavailable}
	case C.OMNI_RDMA_UNKNOWN:
		return callResult{err: ErrUnknown}
	case C.OMNI_RDMA_DEADLINE_EXCEEDED:
		return callResult{err: &transport.UnknownOutcomeError{Cause: context.DeadlineExceeded}}
	default:
		return callResult{err: fmt.Errorf("invalid native RDMA RPC: status %d", int(status))}
	}
}

func (b *backend) Close() error {
	b.mu.Lock()
	if b.closing {
		b.mu.Unlock()
		<-b.closed
		return nil
	}
	b.closing = true
	b.mu.Unlock()
	C.omni_rdma_stop(b.client)
	b.active.Wait()
	C.omni_rdma_close(b.client)
	close(b.closed)
	return nil
}
