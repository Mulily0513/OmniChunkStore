/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 */
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	msg "monitor/transport/protocol/generated"

	grpcgo "google.golang.org/grpc"
)

const defaultMonitorRPCPort = 3333

// monitorClient is the client used by the CLI. It deliberately
// keeps endpoint failover here, so commands do not need to know how a monitor
// cluster elects its leader.
type monitorClient struct {
	endpoints      []string
	dialTimeout    time.Duration
	requestTimeout time.Duration
}

type monitorConfig struct {
	Monitors []string `json:"monitors"`
	MonHost  []string `json:"mon_host"`
	Address  string   `json:"mon_rpc_address"`
	Port     int      `json:"mon_rpc_port"`
}

func newMonitorClient(configPath string, overrides []string, timeout time.Duration) (*monitorClient, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	endpoints := normalizeEndpoints(overrides, defaultMonitorRPCPort)
	if len(endpoints) == 0 {
		if configPath == "" {
			return nil, fmt.Errorf("no monitor endpoint configured; use --monitor or --config")
		}

		data, err := os.ReadFile(configPath)
		if err != nil {
			return nil, fmt.Errorf("read monitor config %q: %w", configPath, err)
		}

		var cfg monitorConfig
		if err := json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("parse monitor config %q: %w", configPath, err)
		}

		port := cfg.Port
		if port == 0 {
			port = defaultMonitorRPCPort
		}
		hosts := cfg.MonHost
		if len(hosts) == 0 {
			hosts = cfg.Monitors
		}
		endpoints = normalizeEndpoints(hosts, port)
		if cfg.Address != "" {
			endpoints = append(normalizeEndpoints([]string{cfg.Address}, port), endpoints...)
			endpoints = uniqueStrings(endpoints)
		}
	}

	if len(endpoints) == 0 {
		return nil, fmt.Errorf("no monitor endpoint found in %q", configPath)
	}

	return &monitorClient{
		endpoints:      endpoints,
		dialTimeout:    timeout,
		requestTimeout: timeout,
	}, nil
}

func normalizeEndpoints(values []string, port int) []string {
	if port <= 0 {
		port = defaultMonitorRPCPort
	}

	result := make([]string, 0, len(values))
	for _, value := range values {
		for _, item := range strings.Split(value, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			result = append(result, normalizeEndpoint(item, port))
		}
	}
	return uniqueStrings(result)
}

func normalizeEndpoint(value string, port int) string {
	if parsed, err := url.Parse(value); err == nil && parsed.Host != "" {
		value = parsed.Host
	}
	if _, _, err := net.SplitHostPort(value); err == nil {
		return value
	}
	if strings.HasPrefix(value, "[") && strings.HasSuffix(value, "]") {
		value = strings.TrimSuffix(strings.TrimPrefix(value, "["), "]")
	}
	return net.JoinHostPort(value, strconv.Itoa(port))
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func (c *monitorClient) request(ctx context.Context, request *msg.Request) (*msg.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var lastErr error
	for _, endpoint := range c.endpoints {
		dialCtx, cancelDial := context.WithTimeout(ctx, c.dialTimeout)
		conn, err := grpcgo.DialContext(dialCtx, endpoint, grpcgo.WithInsecure(), grpcgo.WithBlock())
		cancelDial()
		if err != nil {
			lastErr = fmt.Errorf("connect to monitor %s: %w", endpoint, err)
			continue
		}

		callCtx, cancelCall := context.WithTimeout(ctx, c.requestTimeout)
		response, callErr := msg.NewMonitorServiceClient(conn).Handle(callCtx, request)
		cancelCall()
		_ = conn.Close()
		if callErr == nil {
			return response, nil
		}
		lastErr = fmt.Errorf("request monitor %s: %w", endpoint, callErr)
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("no monitor endpoints configured")
	}
	return nil, lastErr
}

func unexpectedResponse(response *msg.Response, expected string) error {
	if response == nil {
		return fmt.Errorf("monitor returned an empty response; expected %s", expected)
	}
	return fmt.Errorf("monitor returned an unexpected response; expected %s", expected)
}

func (c *monitorClient) status(ctx context.Context) (*msg.GetClusterStatusResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_GetClusterStatusRequest{
			GetClusterStatusRequest: &msg.GetClusterStatusRequest{},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetGetClusterStatusResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "cluster status")
}

func (c *monitorClient) listPools(ctx context.Context) (*msg.ListPoolsResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_ListPoolsRequest{
			ListPoolsRequest: &msg.ListPoolsRequest{},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetListPoolsResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "pool list")
}

func (c *monitorClient) clusterMap(ctx context.Context) (*msg.GetClusterMapResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_GetClusterMapRequest{
			GetClusterMapRequest: &msg.GetClusterMapRequest{
				GomRequest: &msg.GetOsdMapRequest{Currentversion: -1},
				GpmRequest: &msg.GetPgMapRequest{PoolVersions: make(map[int32]int64)},
			},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetGetClusterMapResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "cluster map")
}

func (c *monitorClient) osdMap(ctx context.Context) (*msg.GetOsdMapResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_GetOsdmapRequest{
			GetOsdmapRequest: &msg.GetOsdMapRequest{Currentversion: -1},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetGetOsdmapResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "OSD map")
}

func (c *monitorClient) pgMap(ctx context.Context) (*msg.GetPgMapResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_GetPgmapRequest{
			GetPgmapRequest: &msg.GetPgMapRequest{PoolVersions: make(map[int32]int64)},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetGetPgmapResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "PG map")
}

func (c *monitorClient) stageImmutableTransition(ctx context.Context, transition *msg.StageImmutableTransitionRequest) (*msg.StageImmutableTransitionResponse, error) {
	response, err := c.request(ctx, &msg.Request{Union: &msg.Request_StageImmutableTransition{StageImmutableTransition: transition}})
	if err != nil {
		return nil, err
	}
	if payload := response.GetStageImmutableTransition(); payload != nil && payload.GetTargetEpoch() == transition.GetSourceEpoch()+1 {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "staged immutable transition")
}

func (c *monitorClient) createPool(ctx context.Context, name string, pgCount, pgSize int32, failureDomain string, mode msg.PoolMode, replication *msg.ReplicationPolicy) (*msg.CreatePoolResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_CreatePoolRequest{
			CreatePoolRequest: &msg.CreatePoolRequest{
				Mode:          mode,
				Name:          name,
				Pgcount:       pgCount,
				Pgsize:        pgSize,
				Failuredomain: failureDomain,
				Root:          "defaultroot",
				Replication:   replication,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetCreatePoolResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "pool create")
}

func (c *monitorClient) deletePool(ctx context.Context, name string) (*msg.DeletePoolResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_DeletePoolRequest{
			DeletePoolRequest: &msg.DeletePoolRequest{Name: name},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetDeletePoolResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "pool delete")
}

func (c *monitorClient) setOsdIn(ctx context.Context, osdID int32) (*msg.OsdInResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_OsdInRequest{
			OsdInRequest: &msg.OsdInRequest{Osdid: osdID},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetOsdInResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "OSD in")
}

func (c *monitorClient) setOsdOut(ctx context.Context, osdID int32) (*msg.OsdOutResponse, error) {
	response, err := c.request(ctx, &msg.Request{
		Union: &msg.Request_OsdOutRequest{
			OsdOutRequest: &msg.OsdOutRequest{Osdid: osdID},
		},
	})
	if err != nil {
		return nil, err
	}
	if payload := response.GetOsdOutResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "OSD out")
}

func (c *monitorClient) setClusterFlag(ctx context.Context, flag string, enabled bool) error {
	request := &msg.Request{}
	switch flag {
	case "noout":
		request.Union = &msg.Request_NoOutRequest{NoOutRequest: &msg.NoOutRequest{Set: enabled}}
	case "no-rebalance":
		request.Union = &msg.Request_NoReblanceRequest{NoReblanceRequest: &msg.NoReblanceRequest{Set: enabled}}
	default:
		return fmt.Errorf("unknown cluster flag %q", flag)
	}
	response, err := c.request(ctx, request)
	if err != nil {
		return err
	}
	if flag == "noout" && response.GetNoOutResponse().GetOk() ||
		flag == "no-rebalance" && response.GetNoReblanceResponse().GetOk() {
		return nil
	}
	return fmt.Errorf("Monitor rejected cluster flag %q", flag)
}

func (c *monitorClient) osdConfig(ctx context.Context, id int32) (*msg.OsdConfigResponse, error) {
	response, err := c.request(ctx, &msg.Request{Union: &msg.Request_OsdConfigRequest{
		OsdConfigRequest: &msg.OsdConfigRequest{Osdid: id},
	}})
	if err != nil {
		return nil, err
	}
	if payload := response.GetOsdConfigResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "OSD configuration")
}

func (c *monitorClient) pgReplicas(ctx context.Context, id int32) (*msg.GetPgOsdInfoResponse, error) {
	var pools []int32
	if id != 0 {
		pools = []int32{id}
	}
	response, err := c.request(ctx, &msg.Request{Union: &msg.Request_PgOsdInfoRequest{
		PgOsdInfoRequest: &msg.GetPgOsdInfoRequest{PoolIds: pools},
	}})
	if err != nil {
		return nil, err
	}
	if payload := response.GetPgOsdInfoResponse(); payload != nil {
		return payload, nil
	}
	return nil, unexpectedResponse(response, "PG replica placement")
}
