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
	var client *C.omni_rdma_client
	if result := C.omni_rdma_create(&client); result != C.OMNI_RDMA_OK {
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

type callResult struct {
	data []byte
	err  error
}

func (b *backend) CallProto(ctx context.Context, address, service, method string, request, response proto.Message) error {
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
	payload, err := proto.Marshal(request)
	if err != nil {
		return err
	}
	b.mu.Lock()
	if b.closing || b.count >= 128 {
		b.mu.Unlock()
		return ErrNotSent
	}
	b.count++
	b.active.Add(1)
	b.mu.Unlock()
	completed := make(chan callResult, 1)
	go func() {
		defer b.active.Done()
		defer func() {
			b.mu.Lock()
			b.count--
			b.mu.Unlock()
		}()
		deadline, _ := ctx.Deadline()
		remaining := time.Until(deadline)
		if err := ctx.Err(); err != nil {
			completed <- callResult{err: err}
			return
		}
		if remaining <= 0 {
			completed <- callResult{err: context.DeadlineExceeded}
			return
		}
		millis := uint32(math.Min(math.Ceil(float64(remaining)/float64(time.Millisecond)), math.MaxUint32))
		completed <- b.call(host, uint16(port), service, method, payload, millis)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case result := <-completed:
		if result.err != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				return context.DeadlineExceeded
			}
			return result.err
		}
		return proto.Unmarshal(result.data, response)
	}
}

func (b *backend) call(host string, port uint16, service, method string, payload []byte, millis uint32) callResult {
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
	status := C.omni_rdma_call(b.client, nativeHost, C.uint16_t(port), nativeService, nativeMethod,
		input, C.size_t(len(payload)), C.uint32_t(millis), &output, &size)
	defer C.omni_rdma_free(output)
	switch status {
	case C.OMNI_RDMA_OK:
		if size > math.MaxInt32 {
			return callResult{err: ErrUnknown}
		}
		return callResult{data: C.GoBytes(output, C.int(size))}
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
