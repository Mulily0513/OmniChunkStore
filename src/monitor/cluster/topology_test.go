package cluster

import (
	"context"
	"testing"
)

func TestPoolRootScopesEligibleOSDs(t *testing.T) {
	ctx := context.Background()
	state := New(nil, nil)
	state.osds.Osdinfo[1] = &OSDInfo{Osdid: 1, Host: "inside", IsIn: true, IsUp: true, CoreNum: 1}
	state.osds.Osdinfo[2] = &OSDInfo{Osdid: 2, Host: "outside", IsIn: true, IsUp: true, CoreNum: 1}
	check := func(root string, want ...OSDID) {
		t.Helper()
		tree, nodes, err := state.GetOSDTree(ctx, true, true)
		if err != nil {
			t.Fatal(err)
		}
		domains := flattenTree(ctx, tree, nodes, "osd", root)
		if len(domains) != len(want) {
			t.Fatalf("root %q: got %v, want %v", root, domains, want)
		}
		for index, domain := range domains {
			if len(domain.members) != 1 || domain.members[0].id != want[index] {
				t.Fatalf("root %q: got %v, want %v", root, domains, want)
			}
		}
	}
	check("defaultroot", 1, 2)
	check("missing")
	state.racks = &map[string]BucketConfig{"rack-a": {Name: "rack-a", ParentName: "defaultroot", Level: "rack"}}
	check("defaultroot")
	state.hosts = &map[string]BucketConfig{"inside": {Name: "inside", ParentName: "rack-a", Level: "host"}}
	check("defaultroot", 1)
	state.osds.Osdinfo[1].IsUp = false
	check("defaultroot")
	check("", 2)
}
