/* Copyright (c) 2023-2024 ChinaUnicom
 * omnistore is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
package cluster

import (
	"context"
	"encoding/json"
	etcdapi "monitor/metadata"
	"monitor/observability"
	"monitor/transport/protocol/generated"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"
)

// (fixme) make it configurable
const (
	heartbeatInterval = 3 * time.Second
	// min heartbeats before we mark it up
	minSuccessAttempts = 1
	osdDownInterval    = 10 * time.Second
	osdDownOutInterval = 30 * time.Second
)

func isValidAddress(address string) bool {
	// The address is stored in the OSD map and later passed to getaddrinfo by
	// the data plane.  Docker and Kubernetes commonly advertise a DNS name,
	// so accepting only an IPv4 literal prevents an otherwise healthy OSD from
	// joining a containerized cluster.
	if net.ParseIP(address) != nil {
		return true
	}
	if len(address) == 0 || len(address) > 253 {
		return false
	}
	for _, label := range strings.Split(address, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, char := range label {
			if (char >= 'a' && char <= 'z') ||
				(char >= 'A' && char <= 'Z') ||
				(char >= '0' && char <= '9') || char == '-' {
				continue
			}
			return false
		}
	}
	return true
}

func isValidPort(port uint32) bool {
	return port <= 65535
}

type HeartBeatInfo struct {
	osdid          OSDID
	lastHeartBeat  time.Time
	successCounter int
}

type ClusterState struct {
	NoReblance bool `json:"noReblance"`
	//是否允许down掉的osd经过一段时间自动out
	NoOut bool `json:"noOut"`
}

type clusterIos struct {
	mutex       sync.Mutex
	read_ios    uint64
	read_bytes  uint64
	write_ios   uint64
	write_bytes uint64
	objects     int64
	start       time.Time
}

type UnprocessedEvent struct {
	//在设置NoReblance期间是否有osd由out转为in
	OutToIn bool `json:"outToIn"`
}

type OsdTask struct {
	osdid       int
	stateSwitch STATESWITCH
}

// osdIsUp returns the current state at the point where an asynchronous
// reconciliation task is executed.  Heartbeat and Boot handlers enqueue work
// from different goroutines, so a task can outlive the state transition that
// created it.  Re-checking the state prevents an old down event from being
// applied after a successful recovery (and vice versa).
func (c *Cluster) osdIsUp(osdid int) (bool, bool) {
	c.osds.RwMutex.RLock()
	defer c.osds.RwMutex.RUnlock()

	info, ok := c.osds.Osdinfo[OSDID(osdid)]
	if !ok || info == nil {
		return false, false
	}

	return info.IsUp, true
}

func (task *OsdTask) Process(c *Cluster, ctx context.Context) {
	observability.Info(ctx, "osd: ", task.osdid, " stateSwitch: ", task.stateSwitch)
	if task.stateSwitch == OutToIn {
		c.CheckPgs(ctx, task.osdid, task.stateSwitch)
		if !c.flags.NoReblance {
			c.Reblance(ctx)
			if c.events.OutToIn && ctx.Err() == nil {
				c.events.OutToIn = false
				if err := c.saveClusterUnprocessedEvent(ctx); err != nil {
					c.events.OutToIn = true
				}
			}
		}
		return
	}
	isUp, exists := c.osdIsUp(task.osdid)
	if !exists {
		observability.Warn(ctx, "skip stale OSD task for unknown osd ", task.osdid)
		return
	}
	if task.stateSwitch == UpToDown && isUp {
		observability.Info(ctx, "skip stale down task for recovered osd ", task.osdid)
		return
	}
	if task.stateSwitch == DownToUp && !isUp {
		observability.Info(ctx, "skip stale recovery task for down osd ", task.osdid)
		return
	}

	c.CheckPgs(ctx, task.osdid, task.stateSwitch)
}

// export the cluster status to prometheus, called by monitor
// should return value, not string
func (c *Cluster) ExportClusterStatus() (read_bytes uint64, write_bytes uint64, read_ios uint64, write_ios uint64) {
	c.ios.mutex.Lock()
	defer c.ios.mutex.Unlock()
	return c.ios.read_bytes, c.ios.write_bytes, c.ios.read_ios, c.ios.write_ios
}

func (c *Cluster) OsdTaskrun(ctx context.Context) {
	taskTick := time.NewTicker(1 * time.Second)
	defer taskTick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-taskTick.C:
		}
		for ctx.Err() == nil && !c.osdTasks.IsEmpty() {
			item := c.osdTasks.Dequeue()
			if task, ok := item.(OsdTask); ok {
				c.mutation.Lock()
				task.Process(c, ctx)
				c.mutation.Unlock()
			}
		}
	}
}

// findUsableOsdId finds the first available OSD ID that does not exist in c.osds.
func (c *Cluster) findUsableOsdId() int {
	//let's start from 1, because gogo-protoc omit zero values, stupid...
	id := 1
	for {
		if _, exists := c.osds.Osdinfo[OSDID(id)]; !exists {
			return id
		}
		id++
	}
}

// load OSD state from etcd.
// Example: /osd/info/1 {"address": "10.0.0.1",  "host": "IPSSC004.TMP06.GUIGU-A", "port": 35311, "isup": true}
// should  also load pending create osds
func (c *Cluster) LoadOSDMapFromEtcd(ctx context.Context) (err error) {
	c.osds.RwMutex.Lock()
	c.osds.Osdinfo = make(map[OSDID]*OSDInfo)
	prefix := ConfigOSDMapKey
	osdMap, getErr := c.metadata.Get(ctx, prefix)
	if getErr != nil {
		if getErr == etcdapi.ErrorKeyNotFound {
			c.osds.Version = 0
			c.osds.RwMutex.Unlock()
			return nil
		}
		c.osds.RwMutex.Unlock()
		observability.Error(ctx, getErr)
		return getErr
	}

	if err := json.Unmarshal([]byte(osdMap), &c.osds); err != nil {
		c.osds.RwMutex.Unlock()
		observability.Error(ctx, err)
		return err
	}

	observability.Info(ctx, "Load OSDs done, osd count is:", len(c.osds.Osdinfo), "version is", c.osds.Version)

	//since all osd info is loaded, we can start heart beat
	c.heartbeats = make(map[OSDID]*HeartBeatInfo)
	restoredAt := time.Now()
	for _, info := range c.osds.Osdinfo {
		if c.osdCoreNum == 0 {
			c.osdCoreNum = info.CoreNum
		}
		heartbeat := &HeartBeatInfo{osdid: OSDID(info.Osdid)}
		if info.IsUp {
			heartbeat.lastHeartBeat = restoredAt
		}
		c.heartbeats[OSDID(info.Osdid)] = heartbeat
		// A previous term can end after the OSD map commit and before
		// publishing the affected PG states. Replay the durable transitions.
		if !info.IsPendingCreate && !info.IsIn {
			c.osdTasks.Enqueue(OsdTask{osdid: info.Osdid, stateSwitch: InToOut})
		}
		if !info.IsPendingCreate && !info.IsUp {
			c.osdTasks.Enqueue(OsdTask{osdid: info.Osdid, stateSwitch: UpToDown})
		}
	}
	c.osds.RwMutex.Unlock()

	observability.Info(ctx, "heartbeat info updated")

	return nil
}

func (c *Cluster) LoadClusterStates(ctx context.Context) (err error) {
	key := ConfigStateKey
	data, getErr := c.metadata.Get(ctx, key)
	if getErr != nil {
		if getErr == etcdapi.ErrorKeyNotFound {
			return nil
		}
		observability.Error(ctx, getErr)
		return getErr
	}

	var clusterState ClusterState
	if jerr := json.Unmarshal([]byte(data), &clusterState); jerr != nil {
		observability.Error(ctx, jerr, string(data))
		return jerr
	}

	c.flags = clusterState
	observability.Info(ctx, "load cluster state done. noReblance ", c.flags.NoReblance, " noOut ", c.flags.NoOut)
	return nil
}

func (c *Cluster) saveClusterUnprocessedEvent(ctx context.Context) (err error) {
	pc_buf, err := json.Marshal(c.events)
	if err != nil {
		observability.Error(ctx, err)
		return err
	}

	key := ClusterUnprocessedEvKey

	err = c.metadata.Put(ctx, key, string(pc_buf))
	if err != nil {
		observability.Error(ctx, err)
		return err
	}
	return nil
}

func (c *Cluster) LoadClusterUnprocessedEvent(ctx context.Context) (err error) {
	key := ClusterUnprocessedEvKey
	data, getErr := c.metadata.Get(ctx, key)
	if getErr != nil {
		if getErr == etcdapi.ErrorKeyNotFound {
			return nil
		}
		observability.Error(ctx, getErr)
		return getErr
	}

	var unprocessedEvent UnprocessedEvent
	if jerr := json.Unmarshal([]byte(data), &unprocessedEvent); jerr != nil {
		observability.Error(ctx, jerr, string(data))
		return jerr
	}

	c.events = unprocessedEvent
	observability.Info(ctx, "load unprocessed event of cluster done. OutToIn ", c.events.OutToIn)
	if !c.flags.NoReblance && c.events.OutToIn {
		c.osdTasks.Enqueue(OsdTask{stateSwitch: OutToIn})
	}

	return nil
}

// when a new osd is applied, we append it to c.osds.Osdinfo, and put it into etcd
func (c *Cluster) ProcessApplyIDMessage(ctx context.Context, uuid string) (int, msg.ApplyIDErrorCode) {
	c.mutation.Lock()
	defer c.mutation.Unlock()

	c.osds.RwMutex.Lock()
	for _, info := range c.osds.Osdinfo {
		if uuid == info.Uuid {
			oid := info.Osdid
			c.osds.RwMutex.Unlock()
			// Registration is intentionally idempotent. An OSD may retry after
			// losing the response, and a restart must recover the same logical
			// ID from its durable UUID instead of creating a new OSD entry.
			return oid, msg.ApplyIDErrorCode_ApplyIdOk
		}
	}

	oid := c.findUsableOsdId()

	oi := &OSDInfo{
		Uuid:            uuid,
		IsPendingCreate: true,
		Osdid:           oid,
		IsIn:            false,
		IsUp:            false,
		Address:         "",
		Host:            "",
		ShardedPorts:    map[uint32]ShardPort{},
		Size:            0,
	}

	c.osds.RwMutex.Unlock()
	if err := c.publishOSDs(ctx, map[OSDID]*OSDInfo{OSDID(oid): oi}, false); err != nil {
		return -1, msg.ApplyIDErrorCode_InternalError
	}

	observability.Info(ctx, "successfully update osdmap after newly apply")
	return oid, msg.ApplyIDErrorCode_ApplyIdOk
}

func (c *Cluster) ProcessBootMessage(ctx context.Context, id int32, uuid string, size int64, sharded_ports map[uint32]*msg.ShardCore, host string, address string, core_num uint32, osd_config string) ERRNUM {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	// The UUID is the durable identity of an OSD. The logical ID is only a
	// Monitor allocation, so a boot request must prove that both refer to the
	// same registered device before its address and state are updated.
	if uuid == "" {
		observability.Warn(ctx, "OSD boot request has an empty UUID")
		return OSD_ERR_NOT_APPLY
	}

	if !isValidAddress(address) {
		observability.Warn(ctx, "invalid OSD address.", address)
		return OSD_ERR_ADDRESS_INVALID
	}

	for _, shard_port := range sharded_ports {
		port := shard_port.GetPort()
		if shard_port == nil || !isValidPort(port) {
			observability.Warn(ctx, "invalide port: ", port)
			return OSD_ERR_ADDRESS_INVALID
		}
		var tcpSeen, rdmaSeen bool
		for _, endpoint := range shard_port.GetEndpoints() {
			var seen *bool
			switch endpoint.GetTransport() {
			case msg.EndpointTransport_ENDPOINT_TRANSPORT_TCP:
				seen = &tcpSeen
			case msg.EndpointTransport_ENDPOINT_TRANSPORT_RDMA:
				seen = &rdmaSeen
			}
			if seen == nil || *seen || !isValidAddress(endpoint.GetAddress()) ||
				endpoint.GetPort() == 0 || !isValidPort(endpoint.GetPort()) {
				observability.Warn(ctx, "invalid typed OSD endpoint")
				return OSD_ERR_ADDRESS_INVALID
			}
			*seen = true
		}
	}

	if c.osdCoreNum != 0 && c.osdCoreNum != core_num {
		observability.Warn(ctx, "wrong core number, should be ", c.osdCoreNum)
		return OSD_ERR_CORE_NUM
	}

	shard_port_m := make(map[uint32]ShardPort)
	for shard_id, shard_port := range sharded_ports {
		shardPort := ShardPort{
			Coreid: shard_port.Coreid,
			Port:   shard_port.Port,
		}
		for _, endpoint := range shard_port.GetEndpoints() {
			shardPort.Endpoints = append(shardPort.Endpoints, ShardEndpoint{
				Transport: int32(endpoint.GetTransport()),
				Address:   endpoint.GetAddress(),
				Port:      endpoint.GetPort(),
			})
		}
		shard_port_m[shard_id] = shardPort
	}

	c.osds.RwMutex.Lock()
	oinfo, ok := c.osds.Osdinfo[OSDID(id)]
	if !ok {
		c.osds.RwMutex.Unlock()
		observability.Warn(ctx, "osd is not found in our database.")
		return OSD_ERR_NOT_APPLY
	}
	if oinfo.Uuid != uuid {
		c.osds.RwMutex.Unlock()
		observability.Warn(ctx, "osd UUID does not match the registered OSD ID", id, uuid)
		return OSD_ERR_ID_CONFLICT
	}

	oldIsUp := oinfo.IsUp
	if oldIsUp && (oinfo.Address != address || oinfo.Host != host || oinfo.CoreNum != core_num) {
		c.osds.RwMutex.Unlock()
		observability.Warn(ctx, "osd is up with a different endpoint.")
		return OSD_ERR_ID_CONFLICT
	}
	samePorts := (len(oinfo.ShardedPorts) == 0 && len(shard_port_m) == 0) ||
		reflect.DeepEqual(oinfo.ShardedPorts, shard_port_m)
	if oldIsUp && samePorts {
		// A live OSD may retry Boot after losing the response.  Refresh the
		// heartbeat before returning and enqueue a PG reconciliation: the
		// heartbeat checker may have marked the OSD down, or a PG may still
		// carry a stale down state from the restart race.
		if c.heartbeats == nil {
			c.heartbeats = make(map[OSDID]*HeartBeatInfo)
		}
		if c.heartbeats[OSDID(id)] == nil {
			c.heartbeats[OSDID(id)] = &HeartBeatInfo{osdid: OSDID(id)}
		}
		c.heartbeats[OSDID(id)].lastHeartBeat = time.Now()
		c.heartbeats[OSDID(id)].successCounter = 0
		c.osds.RwMutex.Unlock()
		if c.metadata != nil {
			c.osdTasks.Enqueue(OsdTask{osdid: int(id), stateSwitch: DownToUp})
		}
		observability.Info(ctx, "osd ", id, "boot retry; refreshing heartbeat and PG state.")
		return SUCCESS
	}
	updated := *oinfo
	oinfo = &updated
	c.osds.RwMutex.Unlock()
	oinfo.Config = osd_config

	oldIsIn := oinfo.IsIn
	if oldIsUp {
		oinfo.ShardedPorts = shard_port_m
	} else if oinfo.IsPendingCreate {
		//this is a newly create osd
		oinfo.Address = address
		oinfo.Host = host
		oinfo.ShardedPorts = shard_port_m
		oinfo.IsPendingCreate = false
		oinfo.IsIn = true
		oinfo.IsUp = true
		oinfo.Size = size
		oinfo.CoreNum = core_num
	} else {
		//(todo) check whether any thing changed??
		oinfo.Address = address
		oinfo.Host = host
		oinfo.ShardedPorts = shard_port_m
		oinfo.IsIn = true
		oinfo.IsUp = true
		oinfo.Size = size
		oinfo.CoreNum = core_num
		observability.Info(ctx, "IsPendingCreate is false, this is an update osd")
	}

	newIsUp := oinfo.IsUp
	newIsIn := oinfo.IsIn
	if err := c.publishOSDs(ctx, map[OSDID]*OSDInfo{OSDID(id): oinfo}, true); err != nil {
		return OSD_ERR_UPDATE_STATE_FAILED
	}
	c.osdCoreNum = core_num
	c.osds.RwMutex.Lock()
	c.heartbeats[OSDID(id)].lastHeartBeat = time.Now()
	c.osds.RwMutex.Unlock()

	// A Boot request is also a recovery signal.  Do not require the previous
	// in-memory state to be down: a restart can race with the heartbeat checker
	// and the Monitor may still have the old up state when Boot is received.
	// Reconcile PG availability for both cases, while CheckPgs avoids writing
	// an unchanged state.
	if newIsUp {
		if !oldIsUp {
			observability.Info(ctx, "osd ", id, "from down to up.")
		} else {
			observability.Info(ctx, "osd ", id, "boot retry; refreshing heartbeat and PG state.")
		}
		c.osdTasks.Enqueue(OsdTask{osdid: int(id), stateSwitch: DownToUp})
	}

	//osd由out变为in
	if !oldIsIn && newIsIn {
		observability.Info(ctx, "osd ", id, "from out to in.")
		c.osdTasks.Enqueue(OsdTask{osdid: int(id), stateSwitch: OutToIn})
	}

	observability.Info(ctx, "successfully put to ectd for newly booted osd ", id)
	// c.GetOSDTree(ctx, true, false)
	return SUCCESS
}

func (c *Cluster) ProcessGetOsdMapMessage(ctx context.Context, cv int64, oid int32) ([]*msg.OsdDynamicInfo, int64, msg.OsdMapErrorCode) {
	observability.Info(ctx, "ProcessGetOsdMapMessage")

	c.osds.RwMutex.RLock()
	if len(c.osds.Osdinfo) == 0 {
		c.osds.RwMutex.RUnlock()
		observability.Info(ctx, "no osd created yet")
		return nil, -1, msg.OsdMapErrorCode_noOsdsExist
	}

	//update heartbeat
	if _, ok := c.osds.Osdinfo[OSDID(oid)]; ok {
		observability.Info(ctx, "true heartbeat message")
		c.heartbeats[OSDID(oid)].lastHeartBeat = time.Now()
	} else {
		// this is a normal getosdmap, not for heartbeat
		observability.Info(ctx, "true getosdmap message")
	}

	if cv > c.osds.Version {
		c.osds.RwMutex.RUnlock()
		observability.Info(ctx, "client have higher version, maybe i'm not leader any more")
		return nil, -1, msg.OsdMapErrorCode_clientVersionHigher
	}
	if cv == c.osds.Version {
		c.osds.RwMutex.RUnlock()
		observability.Info(ctx, "client have equal version, maybe i'm not leader any more")
		return nil, cv, msg.OsdMapErrorCode_ok
	}

	var odi []*msg.OsdDynamicInfo
	// osd/state/N reported OSD up.
	for _, osdState := range c.osds.Osdinfo {
		var info msg.OsdDynamicInfo
		info.ShardedPorts = make(map[uint32]*msg.ShardCore)
		info.Osdid = int32(osdState.Osdid)
		info.Address = osdState.Address
		for shard_id, shard_port := range osdState.ShardedPorts {
			var shard_core msg.ShardCore
			shard_core.Coreid = shard_port.Coreid
			shard_core.Port = shard_port.Port
			for _, endpoint := range shard_port.Endpoints {
				shard_core.Endpoints = append(shard_core.Endpoints, &msg.ShardEndpoint{
					Transport: msg.EndpointTransport(endpoint.Transport),
					Address:   endpoint.Address,
					Port:      endpoint.Port,
				})
			}
			info.ShardedPorts[shard_id] = &shard_core
		}
		// info.ShardedPorts = osdState.ShardedPorts
		info.Isin = osdState.IsIn
		info.Isup = osdState.IsUp
		odi = append(odi, &info)
	}
	c.osds.RwMutex.RUnlock()

	observability.Info(ctx, "ProcessGetOsdMapMessage done", odi)
	return odi, c.osds.Version, msg.OsdMapErrorCode_ok
}

// publishOSDs is called with mutation held. Readers retain the previous map
// until etcd accepts the new one. Published OSD records are immutable.
func (c *Cluster) publishOSDs(ctx context.Context, changes map[OSDID]*OSDInfo, bumpVersion bool) error {
	c.osds.RwMutex.RLock()
	version := c.osds.Version
	next := make(map[OSDID]*OSDInfo, len(c.osds.Osdinfo)+len(changes))
	for id, info := range c.osds.Osdinfo {
		next[id] = info
	}
	c.osds.RwMutex.RUnlock()
	recordRebalance := false
	for id, info := range changes {
		old := next[id]
		if info.IsIn && (old == nil || !old.IsIn) {
			recordRebalance = true
		}
		next[id] = info
	}
	if bumpVersion {
		version++
	}
	data, err := json.Marshal(&OsdMap{Version: version, Osdinfo: next})
	if err == nil && recordRebalance && !c.events.OutToIn {
		event := UnprocessedEvent{OutToIn: true}
		var encoded []byte
		encoded, err = json.Marshal(event)
		if err == nil {
			err = c.metadata.NewTxn().Put(ConfigOSDMapKey, string(data)).
				Put(ClusterUnprocessedEvKey, string(encoded)).Commit(ctx)
		}
		if err == nil {
			c.events = event
		}
	} else if err == nil {
		err = c.metadata.Put(ctx, ConfigOSDMapKey, string(data))
	}
	if err != nil {
		observability.Error(ctx, "persist OSD map: ", err)
		return err
	}
	c.osds.RwMutex.Lock()
	for id := range changes {
		if c.heartbeats[id] == nil {
			c.heartbeats[id] = &HeartBeatInfo{osdid: id}
		}
	}
	c.osds.Version, c.osds.Osdinfo = version, next
	c.osds.RwMutex.Unlock()
	return nil
}

func (c *Cluster) ProcessOsdStopMessage(ctx context.Context, id int32) bool {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	info := c.osds.Osdinfo[OSDID(id)]
	if info == nil || !info.IsUp {
		return info != nil
	}
	next := *info
	next.IsUp = false
	if err := c.publishOSDs(ctx, map[OSDID]*OSDInfo{OSDID(id): &next}, true); err != nil {
		return false
	}
	c.osds.RwMutex.Lock()
	if hb := c.heartbeats[OSDID(id)]; hb != nil {
		hb.lastHeartBeat = time.Time{}
		hb.successCounter = 0
	}
	c.osds.RwMutex.Unlock()
	c.osdTasks.Enqueue(OsdTask{osdid: int(id), stateSwitch: UpToDown})
	return true
}

func (c *Cluster) ProcessOsdOutMessage(ctx context.Context, id int32) bool {
	return c.setOSDIn(ctx, OSDID(id), false)
}

func (c *Cluster) ProcessOsdInMessage(ctx context.Context, id int32) bool {
	return c.setOSDIn(ctx, OSDID(id), true)
}

func (c *Cluster) setOSDIn(ctx context.Context, id OSDID, in bool) bool {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	info := c.osds.Osdinfo[id]
	if info == nil {
		return false
	}
	if info.IsIn == in {
		return true
	}
	if in && !info.IsUp {
		return false
	}
	next := *info
	next.IsIn = in
	if err := c.publishOSDs(ctx, map[OSDID]*OSDInfo{id: &next}, true); err != nil {
		return false
	}
	if in {
		c.osdTasks.Enqueue(OsdTask{osdid: int(id), stateSwitch: OutToIn})
	} else {
		c.osdTasks.Enqueue(OsdTask{osdid: int(id), stateSwitch: InToOut})
	}
	return true
}

func (c *Cluster) ProcessNoReblanceMessage(ctx context.Context, set bool) bool {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	next := c.flags
	next.NoReblance = set
	return c.commitFlags(ctx, next)
}

func (c *Cluster) ProcessNoOutMessage(ctx context.Context, set bool) bool {
	c.mutation.Lock()
	defer c.mutation.Unlock()
	next := c.flags
	next.NoOut = set
	return c.commitFlags(ctx, next)
}

func (c *Cluster) commitFlags(ctx context.Context, next ClusterState) bool {
	if next == c.flags {
		return true
	}
	data, err := json.Marshal(next)
	if err != nil {
		observability.Error(ctx, err)
		return false
	}
	if err := c.metadata.Put(ctx, ConfigStateKey, string(data)); err != nil {
		observability.Error(ctx, err)
		return false
	}
	c.osds.RwMutex.Lock()
	c.flags = next
	c.osds.RwMutex.Unlock()
	if !next.NoReblance && c.events.OutToIn {
		c.osdTasks.Enqueue(OsdTask{stateSwitch: OutToIn})
	}
	return true
}

func (c *Cluster) CheckOsdHeartbeat(ctx context.Context) {
	// we should update the osdmap according to heartbeat info
	// if heartbeat failed up to maxFailedAttempts times, we should mark the osd down
	// we run as a time.Ticker, run every heartbeatInterval, check every osd's lastHeartBeat
	heartbeatTicker := time.NewTicker(heartbeatInterval)
	defer heartbeatTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeatTicker.C:
		}
		c.mutation.Lock()
		now := time.Now()
		changes := make(map[OSDID]*OSDInfo)
		var tasks []OsdTask
		c.osds.RwMutex.Lock()
		for id, info := range c.osds.Osdinfo {
			hi := c.heartbeats[id]
			next := *info
			if !info.IsUp {
				if hi.lastHeartBeat.Add(heartbeatInterval).After(now) {
					hi.successCounter++
					next.IsUp = hi.successCounter >= minSuccessAttempts
				}
				if hi.lastHeartBeat.Add(osdDownInterval+osdDownOutInterval).Before(now) && !c.flags.NoOut {
					next.IsIn = false
				}
			} else if hi.lastHeartBeat.Add(osdDownInterval).Before(now) {
				next.IsUp = false
			}
			if next.IsUp != info.IsUp {
				transition := UpToDown
				if next.IsUp {
					transition = DownToUp
				}
				tasks = append(tasks, OsdTask{osdid: int(id), stateSwitch: transition})
			}
			if next.IsIn != info.IsIn {
				tasks = append(tasks, OsdTask{osdid: int(id), stateSwitch: InToOut})
			}
			if next.IsUp != info.IsUp || next.IsIn != info.IsIn {
				changes[id] = &next
			}
		}
		c.osds.RwMutex.Unlock()
		if len(changes) > 0 && c.publishOSDs(ctx, changes, true) == nil {
			c.osds.RwMutex.Lock()
			for _, task := range tasks {
				if task.stateSwitch == DownToUp {
					c.heartbeats[OSDID(task.osdid)].successCounter = 0
				}
				c.osdTasks.Enqueue(task)
			}
			c.osds.RwMutex.Unlock()
		}

		c.mutation.Unlock()
	}
}

func (c *Cluster) getOsdNums(ctx context.Context) (int32, int32, int32) {
	osdNum := 0
	osdUpNum := 0
	osdInNum := 0

	c.osds.RwMutex.RLock()
	osdNum = len(c.osds.Osdinfo)
	for _, osd := range c.osds.Osdinfo {
		if osd.IsUp {
			osdUpNum++
		}
		if osd.IsIn {
			osdInNum++
		}
	}
	c.osds.RwMutex.RUnlock()
	return int32(osdNum), int32(osdUpNum), int32(osdInNum)
}

func (c *Cluster) PorcessGetClusterStatusMessage(ctx context.Context) *msg.GetClusterStatusResponse {
	cluster := &msg.GetClusterStatusResponse{}
	c.osds.RwMutex.RLock()
	states := &msg.ClusterStates{
		NoReblance: c.flags.NoReblance,
		NoOut:      c.flags.NoOut,
	}
	c.osds.RwMutex.RUnlock()
	cluster.ClusterState = states
	for i := 0; i < len(c.monitors); i++ {
		cluster.MonName = append(cluster.MonName, c.monitors[i])
	}

	cluster.OsdNum, cluster.UpOsdNum, cluster.InOsdNum = c.getOsdNums(ctx)
	poolnum, pgnum, pgstat := c.GetPoolPgNum()
	cluster.PoolNum = poolnum
	cluster.PgNum = pgnum
	cluster.PgState = pgstat

	c.ios.mutex.Lock()
	cur := time.Now()
	ms := uint64(cur.Sub(c.ios.start).Milliseconds())

	// observability.Warn(ctx, "ms ", ms)
	cluster.ObjectNum = 0
	if ms == 0 {
		cluster.CliReadBytes = 0
		cluster.CliWriteBytes = 0
		cluster.CliReadIops = 0
		cluster.CliWriteIops = 0
	} else {
		cluster.CliReadBytes = c.ios.read_bytes * 1000 / ms
		cluster.CliWriteBytes = c.ios.write_bytes * 1000 / ms
		cluster.CliReadIops = c.ios.read_ios * 1000 / ms
		cluster.CliWriteIops = c.ios.write_ios * 1000 / ms
	}
	cluster.RecoveryBytes = 0
	cluster.RecoveryObjPs = 0
	c.ios.mutex.Unlock()
	return cluster
}

func (c *Cluster) UpdateClusterIos(ctx context.Context) {
	clusterInterval := 1 * time.Second
	clusterTicker := time.NewTicker(clusterInterval)
	defer clusterTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-clusterTicker.C:
		}
		c.ios.mutex.Lock()
		status := PrintStatus(c.ios.read_bytes, c.ios.write_bytes, c.ios.read_ios, c.ios.write_ios, 0, 0)
		c.ios.read_ios = 0
		c.ios.read_bytes = 0
		c.ios.write_ios = 0
		c.ios.write_bytes = 0
		c.ios.start = time.Now()

		c.ios.mutex.Unlock()
		observability.Info(ctx, "cluster status: ", status)
	}
}

func (c *Cluster) PorcessDataStatisticsMessage(ctx context.Context, data *map[string]*msg.DataStatistics) bool {
	c.ios.mutex.Lock()
	for _, statistics := range *data {
		c.ios.read_ios += statistics.GetReadIos()
		c.ios.read_bytes += statistics.GetReadBytes()
		c.ios.write_ios += statistics.GetWriteIos()
		c.ios.write_bytes += statistics.GetWriteBytes()
		c.ios.objects += statistics.GetObjects()
	}
	c.ios.mutex.Unlock()
	return true
}

func (c *Cluster) ProcessOsdConfigMessage(ctx context.Context, osdid int32) string {
	var config string = ""

	c.osds.RwMutex.RLock()
	info, ok := c.osds.Osdinfo[OSDID(osdid)]
	if ok {
		config = info.Config
	}
	c.osds.RwMutex.RUnlock()

	return config
}

func (c *Cluster) GetOSDMapVersion() int64 {
	c.osds.RwMutex.RLock()
	defer c.osds.RwMutex.RUnlock()
	return c.osds.Version
}
