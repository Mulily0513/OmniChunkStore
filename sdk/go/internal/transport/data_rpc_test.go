package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
)

type policyBackend struct {
	addresses []string
	err       error
}

func (backend *policyBackend) CallProto(_ context.Context, address, _, _ string, _, _ proto.Message) error {
	backend.addresses = append(backend.addresses, address)
	return backend.err
}

func (*policyBackend) Close() error { return nil }

type policyReply struct {
	proto.Message
	transport Transport
}

func (reply *policyReply) SetReplyTransport(kind Transport) { reply.transport = kind }

func TestDataRPCFallbackOnlyBeforeSubmission(t *testing.T) {
	unknown := errors.New("outcome unknown")
	endpoints := []Endpoint{{TCP, "127.0.0.1", 14000}, {RDMA, "127.0.0.2", 15000}}
	for _, test := range []struct {
		name      string
		rdmaError error
		wantError error
		tcpCalls  int
		replyKind Transport
	}{
		{"rdma success", nil, nil, 0, RDMA},
		{"connect failure", ErrConnect, nil, 1, TCP},
		{"unknown outcome", unknown, unknown, 0, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			tcp, rdma := &policyBackend{}, &policyBackend{err: test.rdmaError}
			reply := &policyReply{}
			err := NewDataRPC(tcp, rdma).CallProto(context.Background(), endpoints, "service", "method", nil, reply)
			if !errors.Is(err, test.wantError) || len(tcp.addresses) != test.tcpCalls ||
				len(rdma.addresses) != 1 || rdma.addresses[0] != "127.0.0.2:15000" {
				t.Fatalf("error=%v TCP=%v RDMA=%v", err, tcp.addresses, rdma.addresses)
			}
			if reply.transport != test.replyKind {
				t.Fatalf("reply transport=%q, want %q", reply.transport, test.replyKind)
			}
		})
	}
	if err := NewDataRPC(nil, &policyBackend{}).CallProto(context.Background(), endpoints[:1], "service", "method", nil, nil); !errors.Is(err, ErrNoEndpoint) {
		t.Fatalf("forced RDMA on a TCP-only endpoint: %v", err)
	}
}

func TestDataRPCEndpointCooldownAndProbe(t *testing.T) {
	tcp, rdma := &policyBackend{}, &policyBackend{err: ErrConnect}
	rpc := NewDataRPC(tcp, rdma)
	endpoints := []Endpoint{{RDMA, "127.0.0.1", 14000}, {TCP, "127.0.0.1", 14000}}
	call := func() {
		t.Helper()
		if err := rpc.CallProto(context.Background(), endpoints, "service", "method", nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	call()
	call()
	if len(tcp.addresses) != 2 || len(rdma.addresses) != 1 {
		t.Fatalf("cooldown did not isolate RDMA: TCP=%v RDMA=%v", tcp.addresses, rdma.addresses)
	}
	rdma.err = nil
	rpc.retryAt[endpoints[0]] = time.Now().Add(-time.Second)
	call()
	if len(tcp.addresses) != 2 || len(rdma.addresses) != 2 {
		t.Fatalf("recovered RDMA endpoint was not probed: TCP=%v RDMA=%v", tcp.addresses, rdma.addresses)
	}
	rdma.err = ErrUnknownOutcome
	for attempt := 0; attempt < 2; attempt++ {
		if err := rpc.CallProto(context.Background(), endpoints, "service", "method", nil, nil); !errors.Is(err, ErrUnknownOutcome) {
			t.Fatalf("unknown outcome was bypassed: %v", err)
		}
	}
}

func TestDataRPCEndpointReplacementDoesNotInheritCooldown(t *testing.T) {
	backend := &policyBackend{}
	rpc := NewDataRPC(nil, backend)
	old := Endpoint{RDMA, "127.0.0.1", 14000}
	replacement := Endpoint{RDMA, "127.0.0.1", 14001}
	now := time.Now()
	rpc.recordConnectFailure(old, now)
	if err := rpc.CallProto(context.Background(), []Endpoint{replacement}, "service", "method", nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(backend.addresses) != 1 || backend.addresses[0] != "127.0.0.1:14001" {
		t.Fatalf("replacement was not contacted directly: %v", backend.addresses)
	}
	rpc.recordConnectFailure(replacement, now.Add(endpointCooldown))
	if _, exists := rpc.retryAt[old]; exists {
		t.Fatal("expired health state was not pruned")
	}
}
