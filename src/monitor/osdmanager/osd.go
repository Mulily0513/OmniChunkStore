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
package osdmanager

import (
	"context"
	"encoding/json"
	"monitor/config"
	etcdapi "monitor/metadata"
	"monitor/observability"
	"monitor/placement"
	"monitor/transport/protocol/generated"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"
)

type OSDID = placement.OSDID
type OSDInfo = placement.OSDInfo
type OsdMap = placement.OsdMap
type ShardPort = placement.ShardPort
type STATESWITCH = placement.STATESWITCH

const (
	InToOut  = placement.InToOut
	DownToUp = placement.DownToUp
	UpToDown = placement.UpToDown
	OutToIn  = placement.OutToIn
)

// AllOSDInfo is shared with placement so lifecycle updates and PG placement
// always observe the same OSD map.
var AllOSDInfo = &placement.AllOSDInfo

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

var AllHeartBeatInfo map[OSDID]*HeartBeatInfo

type ClusterState struct {
	NoReblance bool `json:"noReblance"`
	//是否允许down掉的osd经过一段时间自动out
	NoOut bool `json:"noOut"`
}

var CState ClusterState

type clusterIos struct {
	mutex       sync.Mutex
	read_ios    uint64
	read_bytes  uint64
	write_ios   uint64
	write_bytes uint64
	objects     int64
	start       time.Time
}

var csIos clusterIos

type UnprocessedEvent struct {
	//在设置NoReblance期间是否有osd由out转为in
	OutToIn bool `json:"outToIn"`
}

var CSUnprocessedEvent UnprocessedEvent

type OsdTask struct {
	osdid       int
	stateSwitch STATESWITCH
}

var osdTaskQueue = placement.NewQueue()

// osdIsUp returns the current state at the point where an asynchronous
// reconciliation task is executed.  Heartbeat and Boot handlers enqueue work
// from different goroutines, so a task can outlive the state transition that
// created it.  Re-checking the state prevents an old down event from being
// applied after a successful recovery (and vice versa).
func osdIsUp(osdid int) (bool, bool) {
	placement.AllOSDInfo.RwMutex.RLock()
	defer placement.AllOSDInfo.RwMutex.RUnlock()

	info, ok := placement.AllOSDInfo.Osdinfo[placement.OSDID(osdid)]
	if !ok || info == nil {
		return false, false
	}

	info.RwMutex.RLock()
	defer info.RwMutex.RUnlock()
	return info.IsUp, true
}

func (task *OsdTask) Process(ctx context.Context, client *etcdapi.EtcdClient) {
	observability.Info(ctx, "osd: ", task.osdid, " stateSwitch: ", task.stateSwitch)
	isUp, exists := osdIsUp(task.osdid)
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

	if task.stateSwitch == UpToDown {
		// OSD failure reconciliation may update every PG and persist a large
		// pool map.  Keep it out of CheckOsdHeartbeat so a slow etcd write
		// cannot prevent a recovered OSD from being promoted back to up.
		placement.ProcessOsdDown(ctx, client, task.osdid)
	} else if task.stateSwitch == OutToIn {
		placement.Reblance(ctx, client)
	} else {
		placement.CheckPgs(ctx, client, task.osdid, task.stateSwitch)
	}
}

// export the cluster status to prometheus, called by monitor
// should return value, not string
func ExportClusterStatus() (read_bytes uint64, write_bytes uint64, read_ios uint64, write_ios uint64) {
	csIos.mutex.Lock()
	defer csIos.mutex.Unlock()
	return csIos.read_bytes, csIos.write_bytes, csIos.read_ios, csIos.write_ios
}

func OsdTaskrun(ctx context.Context, client *etcdapi.EtcdClient) {
	taskTick := time.NewTicker(1 * time.Second)
	for range taskTick.C {
		for !osdTaskQueue.IsEmpty() {
			item := osdTaskQueue.Dequeue()
			if task, ok := item.(OsdTask); ok {
				task.Process(ctx, client)
			}
		}
	}
}

// findUsableOsdId finds the first available OSD ID that does not exist in AllOSDInfo.
func findUsableOsdId() int {
	//let's start from 1, because gogo-protoc omit zero values, stupid...
	id := 1
	for {
		if _, exists := AllOSDInfo.Osdinfo[OSDID(id)]; !exists {
			return id
		}
		id++
	}
}

// load OSD state from etcd.
// Example: /osd/info/1 {"address": "10.0.0.1",  "host": "IPSSC004.TMP06.GUIGU-A", "port": 35311, "isup": true}
// should  also load pending create osds
func LoadOSDMapFromEtcd(ctx context.Context, client *etcdapi.EtcdClient) (err error) {
	AllOSDInfo.RwMutex.Lock()
	AllOSDInfo.Osdinfo = make(map[OSDID]*OSDInfo)
	prefix := config.ConfigOSDMapKey
	osdMap, getErr := client.Get(ctx, prefix)
	if getErr != nil {
		if getErr == etcdapi.ErrorKeyNotFound {
			AllOSDInfo.Version = 0
			AllOSDInfo.RwMutex.Unlock()
			return nil
		}
		AllOSDInfo.RwMutex.Unlock()
		observability.Error(ctx, getErr)
		return getErr
	}

	if err := json.Unmarshal([]byte(osdMap), AllOSDInfo); err != nil {
		AllOSDInfo.RwMutex.Unlock()
		observability.Error(ctx, err)
		return err
	}

	observability.Info(ctx, "Load OSDs done, osd count is:", len(AllOSDInfo.Osdinfo), "version is", AllOSDInfo.Version)

	//since all osd info is loaded, we can start heart beat
	AllHeartBeatInfo = make(map[OSDID]*HeartBeatInfo)
	restoredAt := time.Now()
	for _, info := range AllOSDInfo.Osdinfo {
		if placement.OSDCoreNum == 0 {
			placement.OSDCoreNum = info.CoreNum
		}
		heartbeat := &HeartBeatInfo{osdid: OSDID(info.Osdid)}
		if info.IsUp {
			heartbeat.lastHeartBeat = restoredAt
		}
		AllHeartBeatInfo[OSDID(info.Osdid)] = heartbeat
	}
	AllOSDInfo.RwMutex.Unlock()

	observability.Info(ctx, "heartbeat info updated")

	return nil
}

func LoadClusterStates(ctx context.Context, client *etcdapi.EtcdClient) (err error) {
	key := config.ConfigStateKey
	data, getErr := client.Get(ctx, key)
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

	CState = clusterState
	observability.Info(ctx, "load cluster state done. noReblance ", CState.NoReblance, " noOut ", CState.NoOut)
	return nil
}

func saveClusterStates(ctx context.Context, client *etcdapi.EtcdClient) (err error) {
	pc_buf, err := json.Marshal(CState)
	if err != nil {
		observability.Error(ctx, err)
		return err
	}

	key := config.ConfigStateKey

	err = client.Put(ctx, key, string(pc_buf))
	if err != nil {
		observability.Error(ctx, err)
		return err
	}
	return nil
}

func saveClusterUnprocessedEvent(ctx context.Context, client *etcdapi.EtcdClient) (err error) {
	pc_buf, err := json.Marshal(CSUnprocessedEvent)
	if err != nil {
		observability.Error(ctx, err)
		return err
	}

	key := config.ClusterUnprocessedEvKey

	err = client.Put(ctx, key, string(pc_buf))
	if err != nil {
		observability.Error(ctx, err)
		return err
	}
	return nil
}

func LoadClusterUnprocessedEvent(ctx context.Context, client *etcdapi.EtcdClient) (err error) {
	key := config.ClusterUnprocessedEvKey
	data, getErr := client.Get(ctx, key)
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

	CSUnprocessedEvent = unprocessedEvent
	observability.Info(ctx, "load unprocessed event of cluster done. OutToIn ", CSUnprocessedEvent.OutToIn)
	if !CState.NoReblance && CSUnprocessedEvent.OutToIn {
		CSUnprocessedEvent.OutToIn = false
		saveClusterUnprocessedEvent(ctx, client)
	}

	return nil
}

func outToInHandler(ctx context.Context, client *etcdapi.EtcdClient, osdId int) {
	if CState.NoReblance {
		if !CSUnprocessedEvent.OutToIn {
			CSUnprocessedEvent.OutToIn = true
			err := saveClusterUnprocessedEvent(ctx, client)
			if err != nil {
				observability.Error(ctx, "save unprocessed event to etcd failed.")
				CSUnprocessedEvent.OutToIn = false
				osdTaskQueue.Enqueue(OsdTask{osdid: osdId, stateSwitch: OutToIn})
			}
		}
	} else {
		osdTaskQueue.Enqueue(OsdTask{osdid: osdId, stateSwitch: OutToIn})
	}
}

// when a new osd is applied, we append it to AllOSDInfo.Osdinfo, and put it into etcd
func ProcessApplyIDMessage(ctx context.Context, client *etcdapi.EtcdClient, uuid string) (int, msg.ApplyIDErrorCode) {

	AllOSDInfo.RwMutex.Lock()
	for _, info := range AllOSDInfo.Osdinfo {
		if uuid == info.Uuid {
			oid := info.Osdid
			AllOSDInfo.RwMutex.Unlock()
			// Registration is intentionally idempotent. An OSD may retry after
			// losing the response, and a restart must recover the same logical
			// ID from its durable UUID instead of creating a new OSD entry.
			return oid, msg.ApplyIDErrorCode_ApplyIdOk
		}
	}

	oid := findUsableOsdId()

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

	AllOSDInfo.Osdinfo[OSDID(oid)] = oi
	// AllOSDInfo.Version++

	if AllHeartBeatInfo == nil {
		AllHeartBeatInfo = make(map[OSDID]*HeartBeatInfo)
	}
	AllHeartBeatInfo[OSDID(oid)] = &HeartBeatInfo{osdid: OSDID((oid)), successCounter: 0}

	osdMap, err := json.Marshal(AllOSDInfo)
	AllOSDInfo.RwMutex.Unlock()

	if err != nil {
		observability.Error(ctx, err)
		return -1, msg.ApplyIDErrorCode_InternalError
	}

	err = client.Put(ctx, config.ConfigOSDMapKey, string(osdMap))
	if err != nil {
		observability.Error(ctx, err)
		return -1, msg.ApplyIDErrorCode_InternalError
	}

	observability.Info(ctx, "successfully update osdmap after newly apply")
	return oid, msg.ApplyIDErrorCode_ApplyIdOk
}

func ProcessBootMessage(ctx context.Context, client *etcdapi.EtcdClient, id int32, uuid string, size int64, sharded_ports map[uint32]*msg.ShardCore, host string, address string, core_num uint32, osd_config string) ERRNUM {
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

	if placement.OSDCoreNum == 0 {
		placement.OSDCoreNum = core_num
	} else if placement.OSDCoreNum != core_num {
		observability.Warn(ctx, "wrong core number, should be ", placement.OSDCoreNum)
		return OSD_ERR_CORE_NUM
	}

	shard_port_m := make(map[uint32]ShardPort)
	for shard_id, shard_port := range sharded_ports {
		shardPort := ShardPort{
			Coreid: shard_port.Coreid,
			Port:   shard_port.Port,
		}
		for _, endpoint := range shard_port.GetEndpoints() {
			shardPort.Endpoints = append(shardPort.Endpoints, placement.ShardEndpoint{
				Transport: int32(endpoint.GetTransport()),
				Address:   endpoint.GetAddress(),
				Port:      endpoint.GetPort(),
			})
		}
		shard_port_m[shard_id] = shardPort
	}

	AllOSDInfo.RwMutex.Lock()
	oinfo, ok := AllOSDInfo.Osdinfo[OSDID(id)]
	if !ok {
		AllOSDInfo.RwMutex.Unlock()
		observability.Warn(ctx, "osd is not found in our database.")
		return OSD_ERR_NOT_APPLY
	}
	if oinfo.Uuid != uuid {
		AllOSDInfo.RwMutex.Unlock()
		observability.Warn(ctx, "osd UUID does not match the registered OSD ID", id, uuid)
		return OSD_ERR_ID_CONFLICT
	}

	oinfo.RwMutex.Lock()

	oldIsUp := oinfo.IsUp
	if oldIsUp && (oinfo.Address != address || oinfo.Host != host || oinfo.CoreNum != core_num) {
		oinfo.RwMutex.Unlock()
		AllOSDInfo.RwMutex.Unlock()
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
		if AllHeartBeatInfo == nil {
			AllHeartBeatInfo = make(map[OSDID]*HeartBeatInfo)
		}
		if AllHeartBeatInfo[OSDID(id)] == nil {
			AllHeartBeatInfo[OSDID(id)] = &HeartBeatInfo{osdid: OSDID(id)}
		}
		AllHeartBeatInfo[OSDID(id)].lastHeartBeat = time.Now()
		AllHeartBeatInfo[OSDID(id)].successCounter = 0
		oinfo.RwMutex.Unlock()
		AllOSDInfo.RwMutex.Unlock()
		if client != nil {
			osdTaskQueue.Enqueue(OsdTask{osdid: int(id), stateSwitch: DownToUp})
		}
		observability.Info(ctx, "osd ", id, "boot retry; refreshing heartbeat and PG state.")
		return SUCCESS
	}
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

	AllOSDInfo.Osdinfo[OSDID(id)] = oinfo
	newIsUp := oinfo.IsUp
	newIsIn := oinfo.IsIn

	oinfo.RwMutex.Unlock()

	AllOSDInfo.Version++

	if _, ok := AllOSDInfo.Osdinfo[OSDID(id)]; ok {
		AllHeartBeatInfo[OSDID(id)].lastHeartBeat = time.Now()
	}

	osdmap, err := json.Marshal(AllOSDInfo)
	AllOSDInfo.RwMutex.Unlock()

	if err != nil {
		observability.Error(ctx, err)
		return OSD_ERR_UPDATE_STATE_FAILED
	}

	err = client.Put(ctx, config.ConfigOSDMapKey, string(osdmap))
	if err != nil {
		observability.Error(ctx, err)
		return OSD_ERR_UPDATE_STATE_FAILED
	}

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
		osdTaskQueue.Enqueue(OsdTask{osdid: int(id), stateSwitch: DownToUp})
	}

	//osd由out变为in
	if !oldIsIn && newIsIn {
		observability.Info(ctx, "osd ", id, "from out to in.")
		outToInHandler(ctx, client, int(id))
	}

	observability.Info(ctx, "successfully put to ectd for newly booted osd ", id)
	// GetOSDTree(ctx, true, false)
	return SUCCESS
}

func ProcessGetOsdMapMessage(ctx context.Context, cv int64, oid int32) ([]*msg.OsdDynamicInfo, int64, msg.OsdMapErrorCode) {
	observability.Info(ctx, "ProcessGetOsdMapMessage")

	AllOSDInfo.RwMutex.RLock()
	if len(AllOSDInfo.Osdinfo) == 0 {
		AllOSDInfo.RwMutex.RUnlock()
		observability.Info(ctx, "no osd created yet")
		return nil, -1, msg.OsdMapErrorCode_noOsdsExist
	}

	//update heartbeat
	if _, ok := AllOSDInfo.Osdinfo[OSDID(oid)]; ok {
		observability.Info(ctx, "true heartbeat message")
		AllHeartBeatInfo[OSDID(oid)].lastHeartBeat = time.Now()
	} else {
		// this is a normal getosdmap, not for heartbeat
		observability.Info(ctx, "true getosdmap message")
	}

	if cv > AllOSDInfo.Version {
		AllOSDInfo.RwMutex.RUnlock()
		observability.Info(ctx, "client have higher version, maybe i'm not leader any more")
		return nil, -1, msg.OsdMapErrorCode_clientVersionHigher
	}
	if cv == AllOSDInfo.Version {
		AllOSDInfo.RwMutex.RUnlock()
		observability.Info(ctx, "client have equal version, maybe i'm not leader any more")
		return nil, cv, msg.OsdMapErrorCode_ok
	}

	var odi []*msg.OsdDynamicInfo
	// osd/state/N reported OSD up.
	for _, osdState := range AllOSDInfo.Osdinfo {
		osdState.RwMutex.RLock()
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
		osdState.RwMutex.RUnlock()
		odi = append(odi, &info)
	}
	AllOSDInfo.RwMutex.RUnlock()

	observability.Info(ctx, "ProcessGetOsdMapMessage done", odi)
	return odi, AllOSDInfo.Version, msg.OsdMapErrorCode_ok
}

func ProcessOsdStopMessage(ctx context.Context, client *etcdapi.EtcdClient, id int32) bool {
	observability.Info(ctx, "ProcessOsdStopMessage osd ", id)

	AllOSDInfo.RwMutex.Lock()
	if len(AllOSDInfo.Osdinfo) == 0 {
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "no osd created yet")
		return false
	}

	osdState, ok := AllOSDInfo.Osdinfo[OSDID(id)]
	if !ok {
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "osd is not found in our database,")
		return false
	}
	osdState.RwMutex.Lock()
	if !osdState.IsUp {
		osdState.RwMutex.Unlock()
		AllOSDInfo.RwMutex.Unlock()
		return true
	}

	osdState.IsUp = false
	osdState.RwMutex.Unlock()
	if hb, ok := AllHeartBeatInfo[OSDID(id)]; ok {
		hb.lastHeartBeat = time.Time{}
		hb.successCounter = 0
	}

	AllOSDInfo.Version++
	osdmap, err := json.Marshal(AllOSDInfo)
	AllOSDInfo.RwMutex.Unlock()

	if err != nil {
		observability.Error(ctx, err)
		return false
	}

	err = client.Put(ctx, config.ConfigOSDMapKey, string(osdmap))
	if err != nil {
		observability.Error(ctx, err)
		return false
	}

	observability.Info(ctx, "successfully put to ectd for newly booted osd ", id)
	// GetOSDTree(ctx, true, false)
	return true
}

func ProcessOsdOutMessage(ctx context.Context, client *etcdapi.EtcdClient, osdid int32) bool {
	observability.Info(ctx, "ProcessOsdOutMessage osd ", osdid)

	AllOSDInfo.RwMutex.Lock()
	if len(AllOSDInfo.Osdinfo) == 0 {
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "no osd created yet")
		return false
	}

	osdState, ok := AllOSDInfo.Osdinfo[OSDID(osdid)]
	if !ok {
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "osd is not found in our database,")
		return false
	}
	osdState.RwMutex.Lock()
	if !osdState.IsIn {
		osdState.RwMutex.Unlock()
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "osd ", osdid, " is in the out state.")
		return true
	}
	osdState.IsIn = false
	osdState.RwMutex.Unlock()

	osdTaskQueue.Enqueue(OsdTask{osdid: int(osdid), stateSwitch: InToOut})
	observability.Info(ctx, "osd ", osdid, " from in to out.")

	AllOSDInfo.Version++
	osdmap, err := json.Marshal(AllOSDInfo)
	AllOSDInfo.RwMutex.Unlock()

	if err != nil {
		observability.Error(ctx, err)
		return false
	}

	err = client.Put(ctx, config.ConfigOSDMapKey, string(osdmap))
	if err != nil {
		observability.Error(ctx, err)
		return false
	}

	observability.Info(ctx, "successfully put to ectd for out osd ", osdid)
	return true
}

func ProcessOsdInMessage(ctx context.Context, client *etcdapi.EtcdClient, osdid int32) bool {
	observability.Info(ctx, "ProcessOsdInMessage osd ", osdid)

	AllOSDInfo.RwMutex.Lock()
	if len(AllOSDInfo.Osdinfo) == 0 {
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "no osd created yet")
		return false
	}

	osdState, ok := AllOSDInfo.Osdinfo[OSDID(osdid)]
	if !ok {
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "osd is not found in our database,")
		return false
	}

	osdState.RwMutex.Lock()
	if osdState.IsIn {
		osdState.RwMutex.Unlock()
		AllOSDInfo.RwMutex.Unlock()
		observability.Info(ctx, "osd ", osdid, " is in the in state.")
		return true
	}
	isUp := osdState.IsUp
	if !isUp {
		osdState.RwMutex.Unlock()
		AllOSDInfo.RwMutex.Unlock()
		observability.Warn(ctx, "osd ", osdid, " is down, can not set in state.")
		return false
	}
	osdState.IsIn = true
	osdState.RwMutex.Unlock()

	if isUp {
		observability.Info(ctx, "osd ", osdid, " from out to in.")
		outToInHandler(ctx, client, int(osdid))
	}
	AllOSDInfo.Version++
	osdmap, err := json.Marshal(AllOSDInfo)
	AllOSDInfo.RwMutex.Unlock()

	if err != nil {
		observability.Error(ctx, err)
		return false
	}

	err = client.Put(ctx, config.ConfigOSDMapKey, string(osdmap))
	if err != nil {
		observability.Error(ctx, err)
		return false
	}

	observability.Info(ctx, "successfully put to ectd for in osd ", osdid)
	return true
}

func ProcessNoReblanceMessage(ctx context.Context, client *etcdapi.EtcdClient, set bool) bool {
	observability.Info(ctx, "process  NoReblanceRequest, NoReblance: ", CState.NoReblance, ", set: ", set)
	if CState.NoReblance != set {
		CState.NoReblance = set
		err := saveClusterStates(ctx, client)
		if err != nil {
			CState.NoReblance = !set
			return false
		}

		if !set && CSUnprocessedEvent.OutToIn {
			//复位NoReblance，且设置NoReblance期间有outToIN事件
			CSUnprocessedEvent.OutToIn = false
			saveClusterUnprocessedEvent(ctx, client)
			osdTaskQueue.Enqueue(OsdTask{osdid: 0, stateSwitch: OutToIn})
		}
	}
	return true
}

func ProcessNoOutMessage(ctx context.Context, client *etcdapi.EtcdClient, set bool) bool {
	observability.Info(ctx, "process  NoOutRequest, NoOut: ", CState.NoOut, ", set: ", set)
	if CState.NoOut != set {
		CState.NoOut = set
		err := saveClusterStates(ctx, client)
		if err != nil {
			CState.NoOut = !set
			return false
		}
	}
	return true
}

func CheckOsdHeartbeat(ctx context.Context, client *etcdapi.EtcdClient) {
	// we should update the osdmap according to heartbeat info
	// if heartbeat failed up to maxFailedAttempts times, we should mark the osd down
	// we run as a time.Ticker, run every heartbeatInterval, check every osd's lastHeartBeat
	heartbeatTicker := time.NewTicker(heartbeatInterval)
	for range heartbeatTicker.C {
		isChange := false
		AllOSDInfo.RwMutex.Lock()
		for _, info := range AllOSDInfo.Osdinfo {
			if !info.IsUp {
				//this osd is previously down, but now we received a heartbeat from it
				hi := AllHeartBeatInfo[OSDID(info.Osdid)]
				if hi.lastHeartBeat.Add(heartbeatInterval).After(time.Now()) {
					hi.successCounter++
					if hi.successCounter >= minSuccessAttempts {
						info.IsUp = true
						isChange = true
						hi.successCounter = 0
						osdTaskQueue.Enqueue(OsdTask{osdid: info.Osdid, stateSwitch: DownToUp})
						observability.Warn(ctx, "osd ", info.Osdid, " from down to up.")
					}
				}
				if hi.lastHeartBeat.Add(osdDownInterval+osdDownOutInterval).Before(time.Now()) && info.IsIn {
					if !CState.NoOut {
						info.IsIn = false
						isChange = true
						osdTaskQueue.Enqueue(OsdTask{osdid: info.Osdid, stateSwitch: InToOut})
						observability.Warn(ctx, "osd ", info.Osdid, " from in to out.")
					}
				}
			} else {
				hi := AllHeartBeatInfo[OSDID(info.Osdid)]
				if hi.lastHeartBeat.Add(osdDownInterval).Before(time.Now()) {
					info.IsUp = false
					isChange = true
					// Do not reconcile PGs inline here.  ProcessOsdDown performs
					// etcd I/O while holding placement state and may take longer
					// than one heartbeat interval.  Queue it so the heartbeat
					// checker remains responsive to a recovered OSD.
					osdTaskQueue.Enqueue(OsdTask{osdid: info.Osdid, stateSwitch: UpToDown})
					observability.Warn(ctx, "osd ", info.Osdid, " from up to down.")
				}
			}
		}
		if isChange {
			AllOSDInfo.Version++
			osdMap, err := json.Marshal(AllOSDInfo)
			AllOSDInfo.RwMutex.Unlock()
			if err != nil {
				observability.Error(ctx, err)
			}

			err = client.Put(ctx, config.ConfigOSDMapKey, string(osdMap))
			if err != nil {
				observability.Error(ctx, err)
			}

			observability.Info(ctx, "successfully update osdmap after heartbeat change")
		} else {
			AllOSDInfo.RwMutex.Unlock()
		}

	}
}

func getOsdNums(ctx context.Context) (int32, int32, int32) {
	osdNum := 0
	osdUpNum := 0
	osdInNum := 0

	AllOSDInfo.RwMutex.RLock()
	osdNum = len(AllOSDInfo.Osdinfo)
	for _, osd := range AllOSDInfo.Osdinfo {
		osd.RwMutex.RLock()
		if osd.IsUp {
			osdUpNum++
		}
		if osd.IsIn {
			osdInNum++
		}
		osd.RwMutex.RUnlock()
	}
	AllOSDInfo.RwMutex.RUnlock()
	return int32(osdNum), int32(osdUpNum), int32(osdInNum)
}

func PorcessGetClusterStatusMessage(ctx context.Context, client *etcdapi.EtcdClient) *msg.GetClusterStatusResponse {
	cluster := &msg.GetClusterStatusResponse{}
	states := &msg.ClusterStates{
		NoReblance: CState.NoReblance,
		NoOut:      CState.NoOut,
	}
	cluster.ClusterState = states
	for i := 0; i < len(config.CONFIG.Monitors); i++ {
		cluster.MonName = append(cluster.MonName, config.CONFIG.Monitors[i])
	}

	cluster.OsdNum, cluster.UpOsdNum, cluster.InOsdNum = getOsdNums(ctx)
	poolnum, pgnum, pgstat := placement.GetPoolPgNum()
	cluster.PoolNum = poolnum
	cluster.PgNum = pgnum
	cluster.PgState = pgstat

	csIos.mutex.Lock()
	cur := time.Now()
	ms := uint64(cur.Sub(csIos.start).Milliseconds())

	// observability.Warn(ctx, "ms ", ms)
	cluster.ObjectNum = 0
	if ms == 0 {
		cluster.CliReadBytes = 0
		cluster.CliWriteBytes = 0
		cluster.CliReadIops = 0
		cluster.CliWriteIops = 0
	} else {
		cluster.CliReadBytes = csIos.read_bytes * 1000 / ms
		cluster.CliWriteBytes = csIos.write_bytes * 1000 / ms
		cluster.CliReadIops = csIos.read_ios * 1000 / ms
		cluster.CliWriteIops = csIos.write_ios * 1000 / ms
	}
	cluster.RecoveryBytes = 0
	cluster.RecoveryObjPs = 0
	csIos.mutex.Unlock()
	return cluster
}

func UpdateClusterIos(ctx context.Context, client *etcdapi.EtcdClient) {
	clusterInterval := 1 * time.Second
	clusterTicker := time.NewTicker(clusterInterval)
	for range clusterTicker.C {
		status := PrintStatus(csIos.read_bytes, csIos.write_bytes, csIos.read_ios, csIos.write_ios, 0, 0)
		observability.Info(ctx, "cluster status: ", status)
		csIos.mutex.Lock()
		csIos.read_ios = 0
		csIos.read_bytes = 0
		csIos.write_ios = 0
		csIos.write_bytes = 0
		csIos.start = time.Now()

		csIos.mutex.Unlock()
	}
}

func PorcessDataStatisticsMessage(ctx context.Context, client *etcdapi.EtcdClient, data *map[string]*msg.DataStatistics) bool {
	csIos.mutex.Lock()
	for _, statistics := range *data {
		csIos.read_ios += statistics.GetReadIos()
		csIos.read_bytes += statistics.GetReadBytes()
		csIos.write_ios += statistics.GetWriteIos()
		csIos.write_bytes += statistics.GetWriteBytes()
		csIos.objects += statistics.GetObjects()
	}
	csIos.mutex.Unlock()
	return true
}

func ProcessOsdConfigMessage(ctx context.Context, client *etcdapi.EtcdClient, osdid int32) string {
	var config string = ""

	AllOSDInfo.RwMutex.RLock()
	info, ok := AllOSDInfo.Osdinfo[OSDID(osdid)]
	if ok {
		info.RwMutex.RLock()
		config = info.Config
		info.RwMutex.RUnlock()
	}
	AllOSDInfo.RwMutex.RUnlock()

	return config
}

func GetOSDMapVersion() int64 {
	AllOSDInfo.RwMutex.RLock()
	defer AllOSDInfo.RwMutex.RUnlock()
	return AllOSDInfo.Version
}
