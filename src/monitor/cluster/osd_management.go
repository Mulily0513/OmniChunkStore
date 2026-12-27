// SPDX-License-Identifier: MulanPSL-2.0
package cluster

import (
	"context"
	"errors"
	"fmt"
	"monitor/config/settings"
	"monitor/transport/protocol/generated"
	"net"
	"net/netip"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const managementEndpointPrefix = "/osd/management/"

var ErrManagementEndpointInUse = errors.New("management endpoint is already bound to another OSD UUID")

// RegisterOSDManagement persists the administrator's intended identity binding.
// A probe may allocate an OSD ID only after verifying the expected UUID.
func (c *Cluster) RegisterOSDManagement(ctx context.Context, id uuid.UUID, endpoint string) error {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	bindings, err := c.metadata.GetWithPrefix(ctx, managementEndpointPrefix)
	if err != nil {
		return err
	}
	key := managementEndpointPrefix + id.String()
	for _, binding := range bindings {
		if binding.Value == endpoint {
			if binding.Key == key {
				return nil
			}
			return ErrManagementEndpointInUse
		}
	}
	return c.metadata.Put(ctx, key, endpoint)
}

func NormalizeOSDManagementEndpoint(endpoint string) (string, error) {
	host, port, err := net.SplitHostPort(endpoint)
	if err != nil || host == "" {
		return "", errors.New("management endpoint must be host:port")
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 {
		return "", errors.New("invalid management port")
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if addr.IsUnspecified() || addr.IsMulticast() {
			return "", errors.New("management address must identify a reachable host")
		}
		host = addr.Unmap().String()
	} else {
		host = strings.ToLower(strings.TrimSuffix(host, "."))
		for _, label := range strings.Split(host, ".") {
			if label == "" || len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
				return "", errors.New("invalid management hostname")
			}
			for _, ch := range label {
				if !(ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-') {
					return "", errors.New("invalid management hostname")
				}
			}
		}
	}
	return net.JoinHostPort(host, strconv.FormatUint(number, 10)), nil
}

func (c *Cluster) OSDManagementRegistrations(ctx context.Context) ([]msg.OSDManagementRegistration, error) {
	bindings, err := c.metadata.GetWithPrefix(ctx, managementEndpointPrefix)
	if err != nil {
		return nil, err
	}
	registrations := make([]msg.OSDManagementRegistration, 0, len(bindings))
	for _, binding := range bindings {
		registrations = append(registrations, msg.OSDManagementRegistration{
			Uuid: strings.TrimPrefix(binding.Key, managementEndpointPrefix), Endpoint: binding.Value,
		})
	}
	return registrations, nil
}

// ObserveOSDReady refreshes a heartbeat only from the current, identified process.
func (c *Cluster) ObserveOSDReady(ctx context.Context, id int32, info *msg.OSDInfoReply, status *msg.OSDStatusReply) bool {
	if !status.GetReady() || status.GetOsdId() != id || status.GetStartupId() != info.GetStartupId() ||
		info.GetShardCount() == 0 || len(info.GetEndpoints()) != int(info.GetShardCount()) {
		return false
	}
	return c.processOSDBoot(ctx, id, info.GetUuid(), info.GetDeviceBytes(), info.GetEndpoints(),
		info.GetHost(), info.GetDataAddress(), info.GetShardCount()) == SUCCESS
}

// DesiredOSDState takes the configuration read revision while cluster map
// publishers are excluded, binding the three views to the same read point.
func (c *Cluster) DesiredOSDState(ctx context.Context, config *settings.Manager, id int32) (*msg.OSDDesiredState, error) {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	snapshot, revision, err := config.DumpWithRevision(ctx)
	if err != nil {
		return nil, err
	}
	effective, err := snapshot.Effective(fmt.Sprintf("osd.%d", id))
	if err != nil {
		return nil, err
	}
	osds, version, code := c.ProcessGetOsdMapMessage(ctx, -1)
	if code != msg.OsdMapErrorCode_ok {
		return nil, fmt.Errorf("cannot read OSD map: %v", code)
	}
	c.pools.RwMutex.RLock()
	hasPools := len(c.pools.pools) != 0
	c.pools.RwMutex.RUnlock()
	pgs := &msg.GetPgMapResponse{}
	if hasPools {
		pgs, err = c.ProcessGetPgMapMessage(ctx, nil, true)
		if err != nil {
			return nil, err
		}
		c.pools.RwMutex.RLock()
		for poolID, layout := range pgs.Pgs {
			pool := c.pools.pools[PoolID(poolID)]
			for _, info := range layout.Pi {
				pg := pool.PoolPgMap.PgMap[strconv.FormatInt(int64(info.Pgid), 10)]
				transition := pg.ImmutableTransition
				info.SealSource = transition != nil && listContain(pg.OsdList, int(id))
				if transition == nil || len(transition.Permit) != migrationPermitSize ||
					(!info.SealSource && !listContain(transition.Targets, int(id))) {
					continue
				}
				work := &msg.ImmutableMigrationWork{
					TargetEpoch:    info.PlacementEpoch + 1,
					Permit:         append([]byte(nil), transition.Permit...),
					RetireSource:   info.SealSource && len(transition.ReadyTargets) == len(transition.Targets),
					ActivateTarget: listContain(transition.Targets, int(id)) && len(transition.RetiredSources) == len(pg.OsdList),
				}
				for _, member := range transition.Targets {
					work.TargetMembers = append(work.TargetMembers, int32(member))
				}
				info.MigrationWork = work
			}
		}
		c.pools.RwMutex.RUnlock()
	}
	return &msg.OSDDesiredState{
		Revision: revision,
		Config:   &msg.ConfigResponse{Revision: effective.Revision, Values: effective.Values},
		OsdMap:   &msg.GetOsdMapResponse{Errorcode: code, Osdmapversion: version, Osds: osds},
		PgMap:    pgs,
	}, nil
}
