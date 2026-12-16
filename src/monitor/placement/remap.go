// SPDX-License-Identifier: MulanPSL-2.0
package placement

// RemapTargets picks a least-loaded eligible OSD from each least-loaded
// failure domain. Each target occupies a different domain from existing
// members and previously selected targets. Inputs are read-only.
func RemapTargets(domains [][]int, load map[int]int32, existing []int, count int) []int {
	members := make(map[int]bool, len(existing))
	for _, id := range existing {
		members[id] = true
	}
	type candidate struct {
		osd  int
		load int64
	}
	var candidates []candidate
	for _, domain := range domains {
		var total int64
		var best int
		for _, id := range domain {
			if members[id] {
				best = 0
				break
			}
			total += int64(load[id])
			if best == 0 || load[id] < load[best] || (load[id] == load[best] && id < best) {
				best = id
			}
		}
		if best != 0 {
			candidates = append(candidates, candidate{best, total})
		}
	}
	var targets []int
	for len(targets) < count && len(candidates) > 0 {
		best := 0
		for i, next := range candidates {
			if next.load < candidates[best].load || (next.load == candidates[best].load && next.osd < candidates[best].osd) {
				best = i
			}
		}
		targets = append(targets, candidates[best].osd)
		candidates = append(candidates[:best], candidates[best+1:]...)
	}
	return targets
}
