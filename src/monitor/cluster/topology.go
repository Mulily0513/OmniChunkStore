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
	"errors"
	"sort"
	"strconv"

	etcdapi "monitor/metadata"
	"monitor/observability"
)

// BucketConfig is /prefix/config/topology/XXX/YYY
type BucketConfig struct {
	Name       string `json:"name,omitempty"`
	ParentName string `json:"parent,omitempty"`
	Level      Level  `json:"level,omitempty"`
}

// Size.
const (
	KiB = 1024
	MiB = (1024 * KiB)
	GiB = (1024 * MiB)
	TiB = (1024 * GiB)
)

type Level string

// rack doesn't work but we add it for now
var allValidLevels = map[Level]bool{"osd": true, "host": true, "rack": true, "root": true}

func (level Level) IsValid() bool {
	return allValidLevels[level]
}

func (level Level) IsOSD() bool {
	return level == "osd"
}

// LoadTopology restores durable host-to-rack and rack-to-root assignments.
func (c *Cluster) LoadTopology(ctx context.Context) error {
	hosts, err := updateBucket(ctx, ConfigHostsPrefix, c.metadata)
	if err != nil {
		return err
	}
	racks, err := updateBucket(ctx, ConfigRacksPrefix, c.metadata)
	if err != nil {
		return err
	}
	c.hosts, c.racks = hosts, racks
	return nil
}

// HostID is for "hostA", "hostB", "hostC", ...
type HostID string

// HostTreeNode all the OSDs info in cluster, up and down
// It contains only necessary ID to indicate the topology. The detailed info are kept somewhere else.
// TODO: add necessary info in it. Should it be generated everytime, or update when Update from state or stats?
type BucketTreeNode struct {
	BucketName string
	Level
	ChildNode map[string]*BucketTreeNode
}

const (
	MinOSDID = 0
)

func (id OSDID) String() string {
	return strconv.FormatUint(uint64(id), 10)
}

// (todo) remove this
func (id OSDID) IsValid() bool {
	return id >= MinOSDID
}

// OSDTreeNode for lp optimizer calculation later.
type OSDTreeNode struct {
	OSDID
	Level
	Weight  float64
	CoreNUm uint32
}

// GetOSDTree return  osd, level and osd tree. It won't update data from etcd.
// If a bucket contains no up child, it won't be returned.
func (c *Cluster) GetOSDTree(ctx context.Context, onlyUp bool, onlyIn bool) (treeMap *map[Level]*map[string]*BucketTreeNode,
	osdNodeMap *map[string]OSDTreeNode, err error) {
	c.osds.RwMutex.RLock()
	if c.osds.Osdinfo == nil {
		c.osds.RwMutex.RUnlock()
		return nil, nil, errors.New("no OSD state")
	}

	allTreeMap := make(map[Level]*map[string]*BucketTreeNode) // The whole tree with all level, root/rack/...
	hostTreeMap := make(map[string]*BucketTreeNode)           // Host ID to bucket.
	osdTreeMap := make(map[string]*BucketTreeNode)            // OSD ID to bucket.
	allOSDNodeMap := make(map[string]OSDTreeNode)             // OSD ID to osd Node map.

	// osd/state/N reported OSD up.
	for osdID, osdState := range c.osds.Osdinfo {
		if !osdState.IsUp && onlyUp {
			observability.Info(ctx, "osd state not up!", osdID)
			continue
		}

		if !osdState.IsIn && onlyIn {
			observability.Info(ctx, "osd state not in!", osdID)
			continue
		}

		addOSDToHostTree(ctx, osdID, osdState, &hostTreeMap, &osdTreeMap, &allOSDNodeMap)
	}
	c.osds.RwMutex.RUnlock()

	allTreeMap[Level("host")] = &hostTreeMap
	allTreeMap[Level("osd")] = &osdTreeMap

	// Iterate /config/topology/hosts/, Host -> Rack.
	if c.hosts != nil {
		racksTreeMap := make(map[string]*BucketTreeNode)
		for _, hostConfig := range *c.hosts {
			if hostConfig.Level != "host" {
				continue
			}
			// Only add hosts which contains OSDs.
			if hostTreeNode, ok := hostTreeMap[hostConfig.Name]; ok {
				if _, ok := racksTreeMap[hostConfig.ParentName]; !ok {
					racksTreeMap[hostConfig.ParentName] = &BucketTreeNode{
						BucketName: hostConfig.ParentName,
						Level:      "rack",
						ChildNode:  make(map[string]*BucketTreeNode),
					}
				}
				racksTreeMap[hostConfig.ParentName].ChildNode[hostConfig.Name] = hostTreeNode
			}
		}
		if len(racksTreeMap) > 0 {
			allTreeMap[Level("rack")] = &racksTreeMap
		}

		// Iterate /config/topology/racks/, Rack -> Root.
		if c.racks != nil {
			rootsTreeMap := make(map[string]*BucketTreeNode)
			for _, rackConfig := range *c.racks {
				if rackConfig.Level != "rack" {
					continue
				}
				// Only add roots which contains racks.
				if rackTreeNode, ok := racksTreeMap[rackConfig.Name]; ok {
					if _, ok := rootsTreeMap[rackConfig.ParentName]; !ok {
						rootsTreeMap[rackConfig.ParentName] = &BucketTreeNode{
							BucketName: rackConfig.ParentName,
							Level:      "root",
							ChildNode:  make(map[string]*BucketTreeNode),
						}
					}
					rootsTreeMap[rackConfig.ParentName].ChildNode[rackConfig.Name] = rackTreeNode
				}
			}
			if len(rootsTreeMap) > 0 {
				allTreeMap[Level("root")] = &rootsTreeMap
			}

			// Not quite necessary to parse /config/topology/root/ here. Just leave it for the future.
		}
	}

	observability.Info(ctx, "GetOSDTree done.")
	for _, level := range allTreeMap {
		if level != nil {
			for _, bucket := range *level {
				observability.Info(ctx, bucket.BucketName, ": level:", bucket.Level, ", child num:", len(bucket.ChildNode))
			}
		}
	}

	return &allTreeMap, &allOSDNodeMap, nil
}

// osdNodeMap may contains more OSD than in hostTreeMap .
func addOSDToHostTree(ctx context.Context,
	osdID OSDID,
	osdState *OSDInfo,
	hostTreeMap *map[string]*BucketTreeNode,
	osdTreeMap *map[string]*BucketTreeNode,
	osdNodeMap *map[string]OSDTreeNode) {
	if osdState == nil || hostTreeMap == nil || osdTreeMap == nil || osdNodeMap == nil {
		return
	}
	host := string(osdState.Host)

	_, exist := (*hostTreeMap)[host]
	if !exist {
		(*hostTreeMap)[host] = &BucketTreeNode{
			BucketName: host,
			Level:      "host",
			ChildNode:  make(map[string]*BucketTreeNode),
		}
	}

	osdIDString := osdID.String()
	osdBucketNode := &BucketTreeNode{
		BucketName: osdIDString,
		Level:      "osd",
	}
	(*osdTreeMap)[osdIDString] = osdBucketNode
	(*hostTreeMap)[host].ChildNode[osdIDString] = osdBucketNode

	(*osdNodeMap)[osdIDString] = OSDTreeNode{
		OSDID:  osdID,
		Level:  "osd",
		Weight: float64(osdState.Size) / GiB,
		// Weight: float64(osdStats.Size) / GiB * osdStats.Reweight,
		CoreNUm: osdState.CoreNum,
	}
}

func updateBucket(ctx context.Context, prefix string, client *etcdapi.EtcdClient) (*map[string]BucketConfig, error) {
	kvs, getErr := client.GetWithPrefix(ctx, prefix)
	if getErr != nil {
		observability.Error(ctx, getErr)
		return nil, getErr
	}

	if len(kvs) == 0 {
		observability.Info(ctx, "no", prefix, "config yet")
		return nil, nil
	}

	bucketMap := make(map[string]BucketConfig)

	for _, kv := range kvs {
		v := kv.Value

		bucketConfig := BucketConfig{}
		if err := json.Unmarshal([]byte(v), &bucketConfig); err != nil {
			observability.Error(ctx, err)
			return nil, err
		}

		// key is not stored here.
		bucketMap[bucketConfig.Name] = bucketConfig
	}

	observability.Warn(ctx, "updateBucket", prefix, "done:")
	for k, v := range bucketMap {
		observability.Info(ctx, k, v)
	}

	return &bucketMap, nil
}

// GetFailureDomainNum returns the number of failure domains in the given tree map.
//
// It takes in a pointer to a map of Level to a map of string to BucketTreeNode, and a failureDomain string as parameters.
// The function returns an integer, which represents the number of failure domains.
func GetFailureDomainNum(treeMap *map[Level]*map[string]*BucketTreeNode, failureDomain string) int {
	if buckets := (*treeMap)[Level(failureDomain)]; buckets != nil {
		return len(*buckets)
	}
	return 0
}

type domainOSD struct {
	id     OSDID
	weight float64
	shards uint32
}

type failureDomain struct {
	name    string
	members []domainOSD
}

// FlattenTree change a topology tree to a flatten tree needed by later optimize calculation.
// Example:
//
//	{
//	  dom1: { '1': 0.873065710067749, '4': 0.873065710067749 },
//	  dom2: { '2': 0.873065710067749, '5': 0.873065710067749 },
//	  dom3: { '3': 0.873065710067749, '6': 0.873065710067749 }
//	}
//
// 2、3参数来自 osdTreeMap, osdNodeMap, osdRevision, terr := cluster.GetOSDTreeUp(ctx)，见 crush.go:55
// 其中2参数其实是所有level的总树，即allTreeMap
func flattenTree(ctx context.Context, treeMap *map[Level]*map[string]*BucketTreeNode,
	osdNodeMap *map[string]OSDTreeNode, domainLevel, poolRoot string) []failureDomain {
	if treeMap == nil || osdNodeMap == nil {
		observability.Error(ctx, "Invalid tree input:", treeMap, osdNodeMap)
		return nil
	}
	if domainLevel == "" {
		observability.Error(ctx, "no failureDomain specified!")
		return nil
	}

	tree := (*treeMap)[Level(domainLevel)]
	if poolRoot != "" {
		for _, level := range []Level{"host", "rack", "root"} {
			buckets := (*treeMap)[level]
			if buckets == nil {
				continue
			}
			if root := (*buckets)[poolRoot]; root != nil {
				selected := make(map[string]*BucketTreeNode)
				poolRootTraversal(ctx, root, &selected, domainLevel)
				tree = &selected
				break
			}
		}
	}

	if tree == nil || len(*tree) == 0 {
		observability.Warn(ctx, "Invalid tree for failure domain:", domainLevel)
		return nil
	}

	domains := make([]failureDomain, 0, len(*tree))
	for name, bucket := range *tree {
		domain := failureDomain{name: name}
		collectDomainOSDs(bucket, *osdNodeMap, &domain.members)
		if len(domain.members) == 0 {
			continue
		}
		sort.Slice(domain.members, func(i, j int) bool {
			a, b := domain.members[i], domain.members[j]
			if a.weight != b.weight {
				return a.weight < b.weight
			}
			return a.id < b.id
		})
		domains = append(domains, domain)
	}
	sort.Slice(domains, func(i, j int) bool { return domains[i].name < domains[j].name })
	return domains
}

/**
 * 遍历指定pool.root（创建时配置）下的root-rack-host-osd树，
 * 当遍历到failureDomain level，会把当前的BucketTreeNode放在出参tree中
 * 如果failureDomain = host，则输出的都是host的BucketTreeNode，表示可以从这个host下选一个osd
 * 如果failureDomain = ost， 则输出的都是osd 的BucketTreeNode，表示可以从这个osd 下选一个osd
 */
func poolRootTraversal(ctx context.Context, poolRoot *BucketTreeNode, tree *map[string]*BucketTreeNode, failureDomain string) {
	if poolRoot == nil {
		return
	}

	observability.Info(ctx, "poolRootTraversal:", poolRoot.BucketName, "level:", poolRoot.Level)
	if string(poolRoot.Level) == failureDomain {
		(*tree)[poolRoot.BucketName] = poolRoot
		observability.Debug(ctx, "*tree:", *tree)
		return
	}

	for _, child := range poolRoot.ChildNode {
		poolRootTraversal(ctx, child, tree, failureDomain)
	}
}

/**
 * root来自poolRootTraversal输出的tree。
 * 此函数会把root展开，把下面的osd都放进osdList数组中。方便后续从中随机取一个osd。
 *
 * 如果failureDomain = osd， 则root就是一个osd  level的BucketTreeNode
 * 如果failureDomain = host，则root就是一个host level的BucketTreeNode
 */
func collectDomainOSDs(bucket *BucketTreeNode, osds map[string]OSDTreeNode, members *[]domainOSD) {
	if bucket.Level.IsOSD() {
		if osd, ok := osds[bucket.BucketName]; ok {
			*members = append(*members, domainOSD{id: osd.OSDID, weight: osd.Weight, shards: osd.CoreNUm})
		}
		return
	}
	for _, child := range bucket.ChildNode {
		collectDomainOSDs(child, osds, members)
	}
}
