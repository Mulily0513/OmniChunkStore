// SPDX-License-Identifier: MulanPSL-2.0
package cluster

const (
	ConfigPoolsKeyPrefix         = "/config/pools/"
	ConfigClusterStatesKeySuffix = "/cluster/states/"
	ConfigOSDMapKey              = "/osd/osdmap"
	ConfigTopologyKeyPrefix      = "/config/topology/"
	ConfigHostsPrefix            = ConfigTopologyKeyPrefix + "hosts/"
	ConfigRacksPrefix            = ConfigTopologyKeyPrefix + "racks/"
	ConfigRootsPrefix            = ConfigTopologyKeyPrefix + "roots/"
	ConfigStateKey               = ConfigClusterStatesKeySuffix + "state"
	ClusterUnprocessedEvKey      = "/cluster/unprocessedev"
)
