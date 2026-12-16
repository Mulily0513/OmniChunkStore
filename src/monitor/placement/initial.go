// SPDX-License-Identifier: MulanPSL-2.0
package placement

import (
	"container/list"
	"context"
	"errors"
	"math"
	"math/rand"
	"monitor/observability"
	"time"
)

type OSD struct {
	ID         int
	ShardCount uint32
}

type PG struct {
	Shard uint32
	OSDs  []int
}

type osdCore struct {
	osdid  int
	coreid uint32
	pgnum  int
}

func searchMinCore(lst *list.List, coreid uint32) *list.Element {
	for e := lst.Front(); e != nil; e = e.Next() {
		osd := e.Value.(*osdCore)
		if osd.coreid == coreid {
			return e
		}
	}
	return nil
}

func sortOsdList(lst *list.List, ele *list.Element) {
	osd := ele.Value.(*osdCore)
	var e *list.Element
	for e = ele.Next(); e != nil; e = e.Next() {
		o := e.Value.(*osdCore)
		if osd.pgnum < o.pgnum {
			break
		}
	}
	if e == nil {
		if ele.Next() != nil {
			lst.MoveToBack(ele)
		}
	} else {
		if e != ele.Next() {
			lst.MoveBefore(ele, e)
		}
	}
}

/**
 * 参数中cfg.OSDTree来自FlattenTree的domainTree，见 crush.go:99
 *    其中每个元素表示一个osd数组，其定义如下：
 *       domainTree[i] = &DomainNode{DomainName: id}
 *       domainTree[i].ChildNode = make([]*TreeNode, 0)
 *   如果failure domain是host, OSDTree就类似 host1:[1 2 3], host2:[4 5 6]
 *   如果failure domain是osd,  OSDTree就类似 1:[1], 2:[2], 3:[3]
 * 为了方便描述，下面注释把OSDTree的key都统称为host，表示failure domain为host。
 * 注释中假设pg_size为3。
 */
// Initial distributes replicas across the supplied failure domains and Shards.
// The returned slice is indexed by PG number and owns its membership lists.
func Initial(ctx context.Context, domains [][]OSD, pg_count, pg_size int, coreNum uint32) ([]PG, error) {
	if pg_count <= 0 || pg_size <= 0 || pg_size > len(domains) || coreNum == 0 {
		return nil, errors.New("invalid initial placement input")
	}
	random := rand.New(rand.NewSource(time.Now().UnixNano()))

	host_count := len(domains)
	pg_per_host := pg_count * pg_size / host_count // 平均值，预计每个host上承担几个pg，向下取整

	/**
	 *  Step 1: 先均匀选取host，以后可以从host下均匀选取osd
	 */
	// 二维数组，存放每个pg下的选取的3个host的索引。
	pg_host_array := make([][]int, pg_count)
	for i := range pg_host_array {
		pg_host_array[i] = make([]int, pg_size)
	}
	// 遍历赋初值-1
	for i := 0; i < pg_count; i++ {
		for j := 0; j < pg_size; j++ {
			pg_host_array[i][j] = -1
		}
	}

	// 因为每个pg下的数组里第一个元素更可能成为leader，所以一定要保证随机
	leader_host_idx := getRandIndex(random, host_count, pg_count)
	observability.Debug(ctx, "leader_host_idx:", leader_host_idx)
	for i := 0; i < pg_count; i++ {
		pg_host_array[i][0] = leader_host_idx[i]
	}

	// 每个pg的除第一个外，剩下的元素就完全随机生成
	for i := 0; i < pg_count; i++ {
		for j := 1; j < pg_size; j++ {
			for {
				rand_idx := random.Intn(host_count)
				if !contains(pg_host_array[i], rand_idx, 0, j) { // 需要跟j前面的不重复
					pg_host_array[i][j] = rand_idx
					break
				}
			}
		}
	}
	observability.Debug(ctx, "pg_host_array:", pg_host_array)

	// 统计每个host上目前有几个pg
	pg_num_on_host := make([]int, host_count)

	pg_on_host_map := make(map[int][]int, 0) // 每个host上到底有哪几个pg
	for i := 0; i < pg_count; i++ {
		for j := 0; j < pg_size; j++ {
			host_idx := pg_host_array[i][j]
			pg_num_on_host[host_idx]++
			pg_on_host_map[host_idx] = append(pg_on_host_map[host_idx], i)
		}
	}
	observability.Info(ctx, "Step 1 done. pg_num_on_host:", pg_num_on_host, "pg_per_host", pg_per_host)

	/**
	 *  Step 2: 如果host还不够均衡，这里应该把他们手动均衡
	 *     示例：pg_num_on_host: [58 68 68 58 62 70]，则最多的是host 5(70个)，最少的是host 0(58个)。
	 *          遍历host 5上的所有pg，找到一个可以迁移走的（包含host 5但不包含host 0），例如[1,2,5]，
	 *          迁移之后变为[1,2,0]。对应的pg_num_on_host也要修改：[59 68 68 58 62 69]
	 *			但如果遍历host 5上每个pg都不满足条件，就break掉。因为会一直循环，没有意义。
	 */
	break_flag := true                       // 如果遍历完一个host都没有完成修改，那么下次循环还是这个host，那就break掉
	for loop := 0; loop < pg_count; loop++ { // loop主要是为了限制循环次数，避免陷入死循环
		// 查找承担pg最多和最少的host
		max_host := max_index(pg_num_on_host[:]) // 使用切片传递参数，避免拷贝
		min_host, second_min_host, third_min_host := top3_min_index(pg_num_on_host[:])
		observability.Debug(ctx, "min:", pg_num_on_host[min_host], "max:", pg_num_on_host[max_host])

		break_flag = true
		if pg_num_on_host[min_host] < pg_per_host ||
			pg_num_on_host[max_host] > pg_per_host+1 { // host上的pg数，只能处于平均值 或 平均值+1

			// 遍历承担pg最多的host上面的每个pg
			for i := 0; i < len(pg_on_host_map[max_host]); i++ {
				pg_id := pg_on_host_map[max_host][i] // 当前遍历到的pg
				// 如果这个pg中：包含 max_host 但不包含 min_host，就可以把 max_host 修改为 min_host
				if contains(pg_host_array[pg_id], max_host, 1, -1) {
					if transfer_one(ctx,
						pg_host_array[pg_id],
						max_host,
						min_host, second_min_host, third_min_host,
						pg_num_on_host[:]) {
						break_flag = false
						// 如果在这个host上已经成功迁移，那就没必要在这个host再进行下去了。break掉进行下一个host。
						break
					}
				}

			}
		}

		if break_flag {
			break
		}
	}
	observability.Info(ctx, "Step 2 done. pg_num_on_host:", pg_num_on_host)

	/**
	 *  Step 3: 从host分配osd和cpu核。如果failure domain是osd，那么每个host下只有一个osd
	 */
	host_map := make([]*list.List, host_count)
	for i := 0; i < host_count; i++ {
		host_map[i] = list.New()

		for shard := uint32(0); shard < coreNum; shard++ {
			for _, node := range domains[i] {
				if node.ShardCount == coreNum {
					host_map[i].PushBack(&osdCore{osdid: node.ID, coreid: shard})
				}
			}
		}
		if host_map[i].Len() == 0 {
			return nil, errors.New("failure domain has no eligible OSD shards")
		}
	}
	observability.Info(ctx, "Step 3 done.")

	/**
	 *  Step 4: 构造返回值
	 */
	result := make([]PG, pg_count)
	for i := range result {
		ppc := &result[i]

		var min_pg_num int = math.MaxInt
		var index int = 0
		var core_id uint32 = 0
		//寻找pg所在的pg_size个host上的有最少pg数量的osd
		for j := 0; j < pg_size; j++ {
			host_idx := pg_host_array[i][j]
			osdEle := host_map[host_idx].Front().Value.(*osdCore)
			if osdEle.pgnum < min_pg_num {
				min_pg_num = osdEle.pgnum
				index = j
				core_id = osdEle.coreid
			}
		}

		for j := 0; j < pg_size; j++ {
			host_idx := pg_host_array[i][j]
			var osdEle *list.Element
			if j == index {
				osdEle = host_map[host_idx].Front()
				osd := osdEle.Value.(*osdCore)
				//pg成员列表
				ppc.Shard = osd.coreid
				ppc.OSDs = append(ppc.OSDs, osd.osdid)
				osd.pgnum++
			} else {
				osdEle = searchMinCore(host_map[host_idx], core_id)
				osd := osdEle.Value.(*osdCore)
				ppc.OSDs = append(ppc.OSDs, osd.osdid)
				osd.pgnum++
			}
			sortOsdList(host_map[host_idx], osdEle)
		}
		observability.Info(ctx, "pg id ", i, " core id: ", core_id, ppc.Shard)

	}

	observability.Info(ctx, "Step 4 done.")

	return result, nil
}

/**
 * 完成一次pg迁移。把pg里最忙碌的host，迁移到最轻松的host上。最轻松的host有3个候选。
 *
 * 参数：
 *    pg: 数组，是pg里面的成员。例： [1, 3, 5]
 *    max_host: 承担pg最多的host。例: 5
 *    min_host, second_min_host, third_min_host: 承担pg最少的3个host，作为候选
 *    pg_num_on_host: 转移结束之后，更新状态使用。
 *
 * 返回值：bool，表示是否进行了一次迁移。
 */
func transfer_one(ctx context.Context, pg []int, max_host int, min_host int, second_min_host int, third_min_host int, pg_num_on_host []int) bool {
	idx := find(pg, max_host, 1, -1)

	if !contains(pg, min_host, 0, -1) { // 只要pg中min_host没有出现过，比如[1,3,5]不能把5迁移到1上
		observability.Debug(ctx, "pg:", pg, "max_host", max_host, "min_host", min_host)
		pg[idx] = min_host // 然后将其换成min_host
		observability.Debug(ctx, "pg:", pg)

		pg_num_on_host[max_host]--
		pg_num_on_host[min_host]++
		return true
	} else if !contains(pg, second_min_host, 0, -1) { // 最小的不满足条件，就尝试第二小的
		observability.Debug(ctx, "pg:", pg, "max_host", max_host, "second_min_host", second_min_host)
		pg[idx] = second_min_host
		observability.Debug(ctx, "pg:", pg)

		pg_num_on_host[max_host]--
		pg_num_on_host[second_min_host]++
		return true
	} else if !contains(pg, third_min_host, 0, -1) { // 第二小的不满足条件，就尝试第三小的
		observability.Debug(ctx, "pg:", pg, "max_host", max_host, "third_min_host", third_min_host)
		pg[idx] = third_min_host
		observability.Debug(ctx, "pg:", pg)

		pg_num_on_host[max_host]--
		pg_num_on_host[third_min_host]++
		return true
	}

	return false
}

/**
 * 获取平均的随机索引。
 * 参数：candidate 一共有多少个待选元素。
 *      need 需要选出多少个待选元素。
 * 返回值： 一个索引数组。每个数字都不超过candidate数。
 * 示例：candidate=3, need=14, 从3个候选者中返回11个索引，尽量平均
 *         14 / 3 = 4 ··· 2
 *      先把candidata循环4次 [0 1 2,  0 1 2,  0 1 2,  0 1 2]
 *      然后剩下2个不能循环的，从3里随机选取2个，如随机选中[0 2]
 */
func getRandIndex(random *rand.Rand, candidate int, need int) []int {
	ans := make([]int, need)
	div := need / candidate        // 除法
	remain := need - div*candidate // 余数

	// 循环div次
	for i := 0; i < div; i++ {
		for j := 0; j < candidate; j++ {
			ans[i*candidate+j] = j
		}
	}

	// 随机选取剩下remain个
	rand_idx := random.Perm(candidate)
	for j := 0; j < remain; j++ {
		ans[div*candidate+j] = rand_idx[j]
	}
	// 可以打乱顺序。
	/* rand.Shuffle(len(ans), func(i, j int) {
		ans[i], ans[j] = ans[j], ans[i]
	}) */
	return ans
}

// array： 在begin和end位置之间，是否有和val相同的元素
// end:    结束位置。负数表示默认end = array的原始长度
func contains(array []int, val int, begin int, end int) bool {
	if end < 0 {
		end = len(array)
	}

	for i := begin; i < len(array) && i < end; i++ {
		if array[i] == val {
			return true
		}
	}
	return false
}

// array： 在begin和end位置之间，和val相同的元素的位置
// end:    结束位置。负数表示默认end = array的原始长度
// except: 除了这个位置之外。负数表示没有except
func find(array []int, val int, begin int, end int) int {
	if end < 0 {
		end = len(array)
	}

	for i := begin; i < len(array) && i < end; i++ {
		if array[i] == val {
			return i
		}
	}
	return -1
}

// 与最大值不同，求最小值时要求最小的3个，作为3个候选
func top3_min_index(array []int) (int, int, int) {
	min_num := 2147483647        // 最小的数字
	second_min_num := 2147483647 // 第二小的数字
	third_min_num := 2147483647  // 第三小的数字
	min_index := -1              // 最小数字的索引
	second_min_index := -1       // 第二小数字的索引
	third_min_index := -1        // 第三小数字的索引
	for i := 0; i < len(array); i++ {
		if array[i] < min_num {
			third_min_num, third_min_index = second_min_num, second_min_index
			second_min_num, second_min_index = min_num, min_index
			min_num, min_index = array[i], i
		} else if array[i] >= min_num && array[i] < second_min_num {
			third_min_num, third_min_index = second_min_num, second_min_index
			second_min_num, second_min_index = array[i], i
		} else if array[i] >= second_min_num && array[i] < third_min_num {
			third_min_num, third_min_index = array[i], i
		}
	}
	return min_index, second_min_index, third_min_index
}

func max_index(array []int) int {
	max_num := -2147483648
	index := -1
	for i := 0; i < len(array); i++ {
		if array[i] > max_num {
			max_num = array[i]
			index = i
		}
	}
	return index
}

/**
 * go语言没有queue，实现一个
 */
