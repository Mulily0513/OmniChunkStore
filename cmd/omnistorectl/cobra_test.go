package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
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
