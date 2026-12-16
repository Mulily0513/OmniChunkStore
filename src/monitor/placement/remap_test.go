// SPDX-License-Identifier: MulanPSL-2.0
package placement

import (
	"reflect"
	"testing"
)

func TestRemapTargetsRespectsDomainsWhenCandidatesAreExhausted(t *testing.T) {
	domains := [][]int{{1, 2}, {3, 4}, {5}}
	load := map[int]int32{1: 1, 2: 1, 3: 8, 4: 0, 5: 2}
	got := RemapTargets(domains, load, []int{1}, 3)
	if !reflect.DeepEqual(got, []int{5, 4}) || load[4] != 0 {
		t.Fatalf("unexpected remap %v and load %v", got, load)
	}
}

func TestRebalanceAddsReplicaWithoutChangingInput(t *testing.T) {
	layout := map[string]RebalancePG{"0": {OsdList: []int{1}, CanAdd: true}}
	domains := [][]int{{1, 2}, {3}}
	got := Rebalance(domains, 2, layout)
	if !reflect.DeepEqual(got["0"], []int{1, 3}) {
		t.Fatalf("unexpected rebalance plan %v", got)
	}
	if !reflect.DeepEqual(layout["0"].OsdList, []int{1}) || len(layout["0"].Target) != 0 {
		t.Fatalf("rebalance mutated its input %v", layout)
	}
}
