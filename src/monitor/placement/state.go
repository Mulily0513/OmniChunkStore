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
package placement

import "sync"

type OSDID int

type ShardPort struct {
	Coreid    uint32          `json:"shardid"`
	Port      uint32          `json:"port"`
	Endpoints []ShardEndpoint `json:"endpoints,omitempty"`
}

type ShardEndpoint struct {
	Transport int32  `json:"transport"`
	Address   string `json:"address"`
	Port      uint32 `json:"port"`
}

// OSDInfo is the monitor's durable description of one OSD.
type OSDInfo struct {
	RwMutex         sync.RWMutex
	Osdid           int                  `json:"osdid"`
	Address         string               `json:"address"`
	Uuid            string               `json:"uuid"`
	Host            string               `json:"host"`
	ShardedPorts    map[uint32]ShardPort `json:"sharded_ports"`
	Size            int64                `json:"size"`
	IsIn            bool                 `json:"isin"`
	IsUp            bool                 `json:"isup"`
	IsPendingCreate bool                 `json:"ispendingcreate"`
	CoreNum         uint32               `json:"corenum"`
	Config          string
}

type OsdMap struct {
	RwMutex sync.RWMutex
	Version int64              `json:"version"`
	Osdinfo map[OSDID]*OSDInfo `json:"osdinfo"`
}

// AllOSDInfo and OSDCoreNum are shared by OSD lifecycle management and PG
// placement. Keeping these shared state definitions here avoids a package
// dependency cycle between osdmanager and placement.
var AllOSDInfo OsdMap
var OSDCoreNum uint32

type STATESWITCH int

const (
	InToOut STATESWITCH = iota + 1
	DownToUp
	UpToDown
	OutToIn
)
