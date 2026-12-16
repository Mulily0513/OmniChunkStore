// SPDX-License-Identifier: MulanPSL-2.0
package placement

import (
	"math"
	"strconv"
)

type RebalancePG struct {
	OsdList      []int
	CanAdd       bool
	Transferable bool
	Target       []int
}

// Rebalance computes candidate replica sets from a pool layout and eligible domains.
func Rebalance(domains [][]int, targetSize int, layout map[string]RebalancePG) map[string][]int {
	if len(domains) == 0 || targetSize == 0 {
		return nil
	}
	pgs := make(map[string]RebalancePG, len(layout))
	for id, pg := range layout {
		pgs[id] = pg
	}

	breakFlag := true
	isRemap := false
	domainPgNum, pgOnDomainMap, pgNumPerOsd, pgDomainMap, osdDomainMap := getDomainPg(domains, pgs)
	pgPerDomain := int32(len(pgs) * targetSize / len(domains))

	/*
	 * 检查pg种osd数量是否少于pool的pgsize,如果是就需要向pg里增加osd
	 */
	for pgIdStr, pgConfig := range pgs {
		if !pgConfig.CanAdd {
			continue
		}
		if len(pgConfig.OsdList) >= targetSize {
			continue
		}

		minPgDomain, secondMinPgDomain, thirdMinPgDomain := top3MinValue(domainPgNum)
		pgId, _ := strconv.Atoi(pgIdStr)

		if addPgOsd(domains, pgs, pgId, pgDomainMap, targetSize,
			minPgDomain, secondMinPgDomain, thirdMinPgDomain,
			domainPgNum, pgOnDomainMap, pgNumPerOsd) {
			isRemap = true
		}
	}

	/*
	 *  domainPgNum是一个map， key是pool的domain名字，value为此domain上面的pg数量
	 *  均衡pg，从pg数量最多的那个domain上迁移pg到pg数量最少的domain上
	 *
	 */
	for loop := 0; loop < len(pgs); loop++ {
		maxPgDomain := getMaxValue(domainPgNum)
		minPgDomain, secondMinPgDomain, thirdMinPgDomain := top3MinValue(domainPgNum)

		breakFlag = true
		//domain的pg数，只能处于平均值 或 平均值+1
		if (*domainPgNum)[minPgDomain] < pgPerDomain ||
			(*domainPgNum)[maxPgDomain] > pgPerDomain+1 {

			//遍历承担pg最多的那个domain上的pg
			for i := 0; i < len((*pgOnDomainMap)[maxPgDomain]); i++ {
				pgId := (*pgOnDomainMap)[maxPgDomain][i]
				//检测maxPgDomain是否在pg中
				if containsDomain(pgDomainMap, pgId, maxPgDomain) {
					if !transferable(pgs, pgId) {
						continue
					}

					if transferPG(domains, pgs, pgId, pgDomainMap, osdDomainMap,
						maxPgDomain, minPgDomain, secondMinPgDomain, thirdMinPgDomain,
						domainPgNum, pgOnDomainMap, pgNumPerOsd) {
						isRemap = true
						breakFlag = false
						break
					}
				}
			}
		}
		if breakFlag {
			break
		}
	}
	if !isRemap {
		return nil
	}
	result := make(map[string][]int)
	for id, pg := range pgs {
		if len(pg.Target) != 0 {
			result[id] = pg.Target
		}
	}
	return result
}

func getDomainPg(domains [][]int, pgs map[string]RebalancePG) (*map[string]int32, *map[string][]int, *map[int]int32, *map[int][]string, *map[int]string) {
	domainPgNum := make(map[string]int32)
	pgOnDomainMap := make(map[string][]int)
	pgNumPerOsd := make(map[int]int32)
	pgDomainMap := make(map[int][]string)
	osdDomainMap := make(map[int]string)

	for index, domain := range domains {
		name := strconv.Itoa(index)
		domainPgNum[name] = 0
		pgOnDomainMap[name] = make([]int, 0)
		for _, osd := range domain {
			osdDomainMap[osd] = name
			pgNumPerOsd[osd] = 0
		}
	}

	pgCount := len(pgs)
	for pgid := 0; pgid < pgCount; pgid++ {
		pg := pgs[strconv.Itoa(pgid)]
		for _, osdId := range pg.OsdList {
			domain := osdDomainMap[osdId]
			domainPgNum[domain]++
			pgOnDomainMap[domain] = append(pgOnDomainMap[domain], pgid)
			pgDomainMap[pgid] = append(pgDomainMap[pgid], domain)
			pgNumPerOsd[osdId]++
		}
	}

	return &domainPgNum, &pgOnDomainMap, &pgNumPerOsd, &pgDomainMap, &osdDomainMap
}

// 检测domain是否在pg中
func containsDomain(pgDomainMap *map[int][]string, pgId int, domain string) bool {
	for _, value := range (*pgDomainMap)[pgId] {
		if value == domain {
			return true
		}
	}
	return false
}

// 检测pg是否可以把domain从成员列表中移除
func transferable(pgs map[string]RebalancePG, pgId int) bool {
	pg := pgs[strconv.Itoa(pgId)]

	return pg.Transferable && len(pg.Target) == 0
}

func removeArrInt(arr []int, val int) []int {
	left, right := 0, len(arr)-1
	for left <= right {
		if arr[left] == val {
			arr[left], arr[right] = arr[right], arr[left]
			right--
		} else {
			left++
		}
	}
	return arr[:left]
}

func changePgDomain(pgDomainMap *map[int][]string, pgId int, srcDomain string, dstDomain string) {
	num := len((*pgDomainMap)[pgId])
	for i := 0; i < num; i++ {
		if srcDomain == (*pgDomainMap)[pgId][i] {
			(*pgDomainMap)[pgId][i] = dstDomain
			break
		}
	}
}

func getMinPgOsd(domains [][]int, domain string, pgNumPerOsd *map[int]int32) int {
	var minOsdPNum int32
	minOsdPNum = math.MaxInt32
	var minOsd int
	if index, err := strconv.Atoi(domain); err == nil {
		for _, osd := range domains[index] {
			if (*pgNumPerOsd)[osd] < minOsdPNum {
				minOsdPNum = (*pgNumPerOsd)[osd]
				minOsd = osd
			}
		}
	}
	return minOsd
}

func addPgOsd(domains [][]int, pgs map[string]RebalancePG, pgId int, pgDomainMap *map[int][]string,
	targetSize int, minPgDomain string, secondMinPgDomain string, thirdMinPgDomain string, domainPgNum *map[string]int32,
	pgOnDomainMap *map[string][]int, pgNumPerOsd *map[int]int32) bool {

	pg := pgs[strconv.Itoa(pgId)]
	var addOsdNum = targetSize - len(pg.OsdList)
	newOsdList := append([]int(nil), pg.OsdList...)
	var addOsd int
	isRemap := false

	for i := 0; i < addOsdNum; i++ {
		if minPgDomain != "" && !containsDomain(pgDomainMap, pgId, minPgDomain) {
			(*domainPgNum)[minPgDomain]++
			(*pgOnDomainMap)[minPgDomain] = append((*pgOnDomainMap)[minPgDomain], pgId)
			(*pgDomainMap)[pgId] = append((*pgDomainMap)[pgId], minPgDomain)
			addOsd = getMinPgOsd(domains, minPgDomain, pgNumPerOsd)
		} else if secondMinPgDomain != "" && !containsDomain(pgDomainMap, pgId, secondMinPgDomain) {
			(*domainPgNum)[secondMinPgDomain]++
			(*pgOnDomainMap)[secondMinPgDomain] = append((*pgOnDomainMap)[secondMinPgDomain], pgId)
			(*pgDomainMap)[pgId] = append((*pgDomainMap)[pgId], secondMinPgDomain)
			addOsd = getMinPgOsd(domains, secondMinPgDomain, pgNumPerOsd)
		} else if thirdMinPgDomain != "" && !containsDomain(pgDomainMap, pgId, thirdMinPgDomain) {
			(*domainPgNum)[thirdMinPgDomain]++
			(*pgOnDomainMap)[thirdMinPgDomain] = append((*pgOnDomainMap)[thirdMinPgDomain], pgId)
			(*pgDomainMap)[pgId] = append((*pgDomainMap)[pgId], thirdMinPgDomain)
			addOsd = getMinPgOsd(domains, thirdMinPgDomain, pgNumPerOsd)
		} else {
			continue
		}

		isRemap = true
		(*pgNumPerOsd)[addOsd]++
		newOsdList = append(newOsdList, addOsd)
	}
	if isRemap {
		pg.Target = newOsdList
		pgs[strconv.Itoa(pgId)] = pg
	}
	return isRemap
}

func transferPG(domains [][]int, pgs map[string]RebalancePG, pgId int, pgDomainMap *map[int][]string,
	osdDomainMap *map[int]string, maxPgDomain string, minPgDomain string, secondMinPgDomain string,
	thirdMinPgDomain string, domainPgNum *map[string]int32, pgOnDomainMap *map[string][]int,
	pgNumPerOsd *map[int]int32) bool {

	pg := pgs[strconv.Itoa(pgId)]
	var newOsdList []int
	var srcOsd int
	var dstOsd int
	for _, osd := range pg.OsdList {
		domain, ok := (*osdDomainMap)[osd]
		if ok && domain == maxPgDomain {
			srcOsd = osd
		} else {
			newOsdList = append(newOsdList, osd)
		}
	}

	if minPgDomain != "" && !containsDomain(pgDomainMap, pgId, minPgDomain) {
		(*domainPgNum)[maxPgDomain]--
		(*domainPgNum)[minPgDomain]++
		(*pgOnDomainMap)[maxPgDomain] = removeArrInt((*pgOnDomainMap)[maxPgDomain], pgId)
		(*pgOnDomainMap)[minPgDomain] = append((*pgOnDomainMap)[minPgDomain], pgId)
		changePgDomain(pgDomainMap, pgId, maxPgDomain, minPgDomain)
		dstOsd = getMinPgOsd(domains, minPgDomain, pgNumPerOsd)
	} else if secondMinPgDomain != "" && !containsDomain(pgDomainMap, pgId, secondMinPgDomain) {
		(*domainPgNum)[maxPgDomain]--
		(*domainPgNum)[secondMinPgDomain]++
		(*pgOnDomainMap)[maxPgDomain] = removeArrInt((*pgOnDomainMap)[maxPgDomain], pgId)
		(*pgOnDomainMap)[secondMinPgDomain] = append((*pgOnDomainMap)[secondMinPgDomain], pgId)
		changePgDomain(pgDomainMap, pgId, maxPgDomain, secondMinPgDomain)
		dstOsd = getMinPgOsd(domains, secondMinPgDomain, pgNumPerOsd)
	} else if thirdMinPgDomain != "" && !containsDomain(pgDomainMap, pgId, thirdMinPgDomain) {
		(*domainPgNum)[maxPgDomain]--
		(*domainPgNum)[thirdMinPgDomain]++
		(*pgOnDomainMap)[maxPgDomain] = removeArrInt((*pgOnDomainMap)[maxPgDomain], pgId)
		(*pgOnDomainMap)[thirdMinPgDomain] = append((*pgOnDomainMap)[thirdMinPgDomain], pgId)
		changePgDomain(pgDomainMap, pgId, maxPgDomain, thirdMinPgDomain)
		dstOsd = getMinPgOsd(domains, thirdMinPgDomain, pgNumPerOsd)
	} else {
		return false
	}
	(*pgNumPerOsd)[srcOsd]--
	(*pgNumPerOsd)[dstOsd]++
	newOsdList = append(newOsdList, dstOsd)
	pg.Target = newOsdList
	pgs[strconv.Itoa(pgId)] = pg

	return true
}

func top3MinValue(mp *map[string]int32) (string, string, string) {
	var minVal int32 = math.MaxInt32
	var secondMinVal int32 = math.MaxInt32
	var thirdMinVal int32 = math.MaxInt32
	var minKey string
	var secondMinKey string
	var thirdMinKey string

	for key, value := range *mp {
		if value < minVal {
			thirdMinVal, thirdMinKey = secondMinVal, secondMinKey
			secondMinVal, secondMinKey = minVal, minKey
			minVal, minKey = value, key
		} else if value >= minVal && value < secondMinVal {
			thirdMinVal, thirdMinKey = secondMinVal, secondMinKey
			secondMinVal, secondMinKey = value, key
		} else if value >= secondMinVal && value < thirdMinVal {
			thirdMinVal, thirdMinKey = value, key
		}
	}
	return minKey, secondMinKey, thirdMinKey
}

func getMaxValue(mp *map[string]int32) string {
	var maxVal int32 = 0
	var maxKey string
	for key, value := range *mp {
		if value > maxVal {
			maxKey = key
			maxVal = value
		}
	}
	return maxKey
}
