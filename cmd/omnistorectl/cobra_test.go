package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"reflect"
	"testing"

	msg "monitor/transport/protocol/generated"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testMonitor struct {
	msg.UnimplementedMonitorServiceServer
	handle func(*msg.Request) (*msg.Response, error)
}

func (m testMonitor) Handle(_ context.Context, request *msg.Request) (*msg.Response, error) {
	return m.handle(request)
}

func serveMonitor(t *testing.T, monitor testMonitor) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	msg.RegisterMonitorServiceServer(server, monitor)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func TestOSDListJSONFailsOver(t *testing.T) {
	rejected := serveMonitor(t, testMonitor{handle: func(*msg.Request) (*msg.Response, error) {
		return nil, status.Error(codes.Unavailable, "not serving Monitor requests")
	}})
	osd := &msg.OsdDynamicInfo{Osdid: 2, Isup: true, Isin: true, Address: "127.0.0.1",
		ShardedPorts: map[uint32]*msg.ShardCore{0: {Port: 4000}}}
	healthy := serveMonitor(t, testMonitor{handle: func(request *msg.Request) (*msg.Response, error) {
		if request.GetGetOsdmapRequest().GetCurrentversion() != -1 {
			return nil, status.Error(codes.InvalidArgument, "expected a full OSD map")
		}
		return &msg.Response{Union: &msg.Response_GetOsdmapResponse{
			GetOsdmapResponse: &msg.GetOsdMapResponse{Osds: []*msg.OsdDynamicInfo{osd}},
		}}, nil
	}})
	cmd := newRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--monitor", rejected + "," + healthy, "osd", "list", "--output", "json"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	var response msg.GetOsdMapResponse
	if err := json.Unmarshal(out.Bytes(), &response); err != nil {
		t.Fatalf("invalid JSON %q: %v", out.String(), err)
	}
	if len(response.Osds) != 1 {
		t.Fatalf("unexpected OSD map: %v", response.Osds)
	}
	got := response.Osds[0]
	if got.GetOsdid() != 2 || got.GetAddress() != "127.0.0.1" || !got.GetIsup() || !got.GetIsin() ||
		got.GetShardedPorts()[0].GetPort() != 4000 {
		t.Fatalf("unexpected OSD details: %v", got)
	}
}

func TestPGMigratePreservesOrderAndSourceEpoch(t *testing.T) {
	endpoint := serveMonitor(t, testMonitor{handle: func(request *msg.Request) (*msg.Response, error) {
		transition := request.GetStageImmutableTransition()
		if transition.GetPoolId() != 2 || transition.GetPgId() != 0 || transition.GetSourceEpoch() != 9 ||
			!reflect.DeepEqual(transition.GetTargetMembers(), []int32{4, 1, 2}) {
			return nil, status.Error(codes.InvalidArgument, "unexpected migration request")
		}
		return &msg.Response{Union: &msg.Response_StageImmutableTransition{
			StageImmutableTransition: &msg.StageImmutableTransitionResponse{TargetEpoch: 10},
		}}, nil
	}})
	cmd := newRootCommand()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetArgs([]string{"--monitor", endpoint, "pg", "migrate", "2", "0", "9", "4", "1", "2"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(output.Bytes(), []byte("epoch 10; not yet published")) {
		t.Fatalf("unexpected output: %s", output.String())
	}
}

func TestPoolCreateErasurePolicy(t *testing.T) {
	endpoint := serveMonitor(t, testMonitor{handle: func(request *msg.Request) (*msg.Response, error) {
		create := request.GetCreatePoolRequest()
		policy := create.GetReplication()
		layout := policy.GetErasure()
		if create.GetMode() != msg.PoolMode_IMMUTABLE || create.GetPgsize() != 6 || policy.GetVersion() != 3 ||
			policy.GetReplicas() != 0 || policy.GetWriteAcks() != 0 || layout.GetVersion() != 1 ||
			layout.GetData() != 4 || layout.GetParity() != 2 {
			return nil, status.Error(codes.InvalidArgument, "invalid EC pool policy")
		}
		return &msg.Response{Union: &msg.Response_CreatePoolResponse{
			CreatePoolResponse: &msg.CreatePoolResponse{Poolid: 1},
		}}, nil
	}})
	for _, test := range []struct {
		name string
		args []string
		ok   bool
	}{
		{"inferred width", []string{"--mode=immutable", "--ec=4+2"}, true},
		{"matching width", []string{"--mode=immutable", "--ec=4+2", "--pg-size=6"}, true},
		{"mismatched width", []string{"--mode=immutable", "--ec=4+2", "--pg-size=3"}, false},
		{"replica acknowledgements", []string{"--mode=immutable", "--ec=4+2", "--write-acks=6"}, false},
		{"mutable", []string{"--mode=mutable", "--ec=4+2"}, false},
		{"unsupported layout", []string{"--mode=immutable", "--ec=3+1"}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cmd := newRootCommand()
			var output bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			cmd.SetArgs(append([]string{"--monitor", endpoint, "pool", "create", "--name=ec-test", "--pg-count=1"}, test.args...))
			if err := cmd.Execute(); (err == nil) != test.ok {
				t.Fatalf("pool create: expected success=%t, got %v (%s)", test.ok, err, output.String())
			}
		})
	}
}

func TestClusterFlags(t *testing.T) {
	for _, test := range []struct {
		action, flag string
		enabled      bool
	}{{"set", "noout", true}, {"unset", "no-rebalance", false}} {
		t.Run(test.action+" "+test.flag, func(t *testing.T) {
			endpoint := serveMonitor(t, testMonitor{handle: func(request *msg.Request) (*msg.Response, error) {
				if payload := request.GetNoOutRequest(); test.flag == "noout" && payload != nil && payload.GetSet() == test.enabled {
					return &msg.Response{Union: &msg.Response_NoOutResponse{NoOutResponse: &msg.NoOutResponse{Ok: true}}}, nil
				}
				if payload := request.GetNoReblanceRequest(); test.flag == "no-rebalance" && payload != nil && payload.GetSet() == test.enabled {
					return &msg.Response{Union: &msg.Response_NoReblanceResponse{NoReblanceResponse: &msg.NoReblanceResponse{Ok: true}}}, nil
				}
				return nil, status.Error(codes.InvalidArgument, "unexpected cluster flag request")
			}})
			cmd := newRootCommand()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetArgs([]string{"--monitor", endpoint, "cluster", test.action, test.flag})
			if err := cmd.Execute(); err != nil {
				t.Fatal(err)
			}
			if want := test.action + " " + test.flag + "\n"; out.String() != want {
				t.Fatalf("output %q, want %q", out.String(), want)
			}
		})
	}
}

func TestOSDManagementRegistration(t *testing.T) {
	const id = "885ff7ee-c0bb-4fb1-9ed9-6a9dd4132466"
	const endpoint = "osd-one:4777"
	server := serveMonitor(t, testMonitor{handle: func(request *msg.Request) (*msg.Response, error) {
		registration := request.GetRegisterOsdManagement()
		if registration.GetUuid() != id || registration.GetEndpoint() != endpoint {
			return nil, status.Error(codes.InvalidArgument, "invalid OSD registration")
		}
		return &msg.Response{Union: &msg.Response_OsdManagementRegistration{
			OsdManagementRegistration: &msg.OSDManagementRegistration{Uuid: id, Endpoint: endpoint},
		}}, nil
	}})
	cmd := newRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--monitor", server, "osd", "register", id, endpoint})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != id+" "+endpoint+"\n" {
		t.Fatalf("unexpected registration output %q", got)
	}
}
