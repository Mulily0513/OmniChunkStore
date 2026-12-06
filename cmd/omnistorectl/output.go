package main

import (
	"fmt"
	"io"
	"sort"
	"strings"

	msg "monitor/transport/protocol/generated"

	"github.com/charmbracelet/lipgloss"
)

var (
	cliTitleStyle  = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("86EFAC"))
	cliHeaderStyle = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("99C2FF"))
	cliGoodStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("86EFAC"))
	cliWarnStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("FDE68A"))
	cliBadStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("FCA5A5"))
)

func printCLIClusterStatus(out io.Writer, status *msg.GetClusterStatusResponse) {
	if status == nil {
		fmt.Fprintln(out, cliBadStyle.Render("cluster status is empty"))
		return
	}

	health := cliGoodStyle.Render("HEALTH_OK")
	if status.GetUpOsdNum() != status.GetOsdNum() || status.GetInOsdNum() != status.GetOsdNum() {
		health = cliWarnStyle.Render("HEALTH_WARN")
	}
	if status.GetOsdNum() == 0 || status.GetUpOsdNum() == 0 {
		health = cliBadStyle.Render("HEALTH_ERR")
	}

	flags := make([]string, 0, 2)
	if state := status.GetClusterState(); state != nil {
		if state.GetNoReblance() {
			flags = append(flags, "no-rebalance")
		}
		if state.GetNoOut() {
			flags = append(flags, "noout")
		}
	}
	if len(flags) == 0 {
		flags = append(flags, "-")
	}

	fmt.Fprintln(out, cliTitleStyle.Render("OmniStore cluster"))
	fmt.Fprintf(out, "  status     %s\n", health)
	fmt.Fprintf(out, "  monitors   %d  (%s)\n", len(status.GetMonName()), strings.Join(status.GetMonName(), ", "))
	fmt.Fprintf(out, "  OSDs       %d total, %d up, %d in\n", status.GetOsdNum(), status.GetUpOsdNum(), status.GetInOsdNum())
	fmt.Fprintf(out, "  data       %d pools, %d PGs, %d objects\n", status.GetPoolNum(), status.GetPgNum(), status.GetObjectNum())
	fmt.Fprintf(out, "  flags      %s\n", strings.Join(flags, ", "))

	if pgState := status.GetPgState(); pgState != nil {
		fmt.Fprintf(out, "  PG states  active=%d creating=%d undersize=%d down=%d remapped=%d\n",
			pgState.GetActiveNum(), pgState.GetCreatingNum(), pgState.GetUndersizeNum(),
			pgState.GetDownNum(), pgState.GetRemapNum())
	}
	printStatistics(out, status)
}

func printCLIPools(out io.Writer, pools []*msg.Poolinfo) {
	fmt.Fprintln(out, cliTitleStyle.Render("Pools"))
	if len(pools) == 0 {
		fmt.Fprintln(out, "  no pools")
		return
	}
	sort.Slice(pools, func(i, j int) bool { return pools[i].GetPoolid() < pools[j].GetPoolid() })
	fmt.Fprintf(out, "%s\n", cliHeaderStyle.Render(fmt.Sprintf("%-6s %-24s %-10s %-8s %-9s %-16s %s", "ID", "NAME", "MODE", "PGs", "REPLICAS", "DOMAIN", "ROOT")))
	for _, pool := range pools {
		fmt.Fprintf(out, "%-6d %-24s %-10s %-8d %-9d %-16s %s\n", pool.GetPoolid(), pool.GetName(), pool.GetMode().String(), pool.GetPgcount(), pool.GetPgsize(), pool.GetFailuredomain(), pool.GetRoot())
	}
}

func printCLIOSDs(out io.Writer, osds []*msg.OsdDynamicInfo, detail bool) {
	fmt.Fprintln(out, cliTitleStyle.Render("OSDs"))
	if len(osds) == 0 {
		fmt.Fprintln(out, "  no OSDs")
		return
	}
	sort.Slice(osds, func(i, j int) bool { return osds[i].GetOsdid() < osds[j].GetOsdid() })
	if !detail {
		fmt.Fprintf(out, "%s\n", cliHeaderStyle.Render(fmt.Sprintf("%-6s %-28s %-8s %-8s", "ID", "ADDRESS", "UP", "IN")))
		for _, osd := range osds {
			fmt.Fprintf(out, "%-6d %-28s %-8s %-8s\n", osd.GetOsdid(), osd.GetAddress(), boolWord(osd.GetIsup()), boolWord(osd.GetIsin()))
		}
		return
	}

	fmt.Fprintf(out, "%s\n", cliHeaderStyle.Render(fmt.Sprintf("%-6s %-28s %-8s %-8s %-8s %-8s %-8s", "ID", "ADDRESS", "UP", "IN", "CORE", "SHARD", "PORT")))
	for _, osd := range osds {
		ports := sortedShardPorts(osd.GetShardedPorts())
		if len(ports) == 0 {
			fmt.Fprintf(out, "%-6d %-28s %-8s %-8s %-8s %-8s %-8s\n", osd.GetOsdid(), osd.GetAddress(), boolWord(osd.GetIsup()), boolWord(osd.GetIsin()), "-", "-", "-")
			continue
		}
		for _, port := range ports {
			fmt.Fprintf(out, "%-6d %-28s %-8s %-8s %-8d %-8d %-8d\n", osd.GetOsdid(), osd.GetAddress(), boolWord(osd.GetIsup()), boolWord(osd.GetIsin()), port.Coreid, port.ShardID, port.Port)
		}
	}
}

type shardPort struct {
	ShardID uint32
	Coreid  uint32
	Port    uint32
}

func sortedShardPorts(ports map[uint32]*msg.ShardCore) []shardPort {
	ids := make([]int, 0, len(ports))
	for id := range ports {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	result := make([]shardPort, 0, len(ids))
	for _, id := range ids {
		port := ports[uint32(id)]
		if port == nil {
			continue
		}
		result = append(result, shardPort{ShardID: uint32(id), Coreid: port.GetCoreid(), Port: port.GetPort()})
	}
	return result
}

func printCLIPGs(out io.Writer, response *msg.GetPgMapResponse) {
	fmt.Fprintln(out, cliTitleStyle.Render("Placement groups"))
	if response == nil || len(response.GetPgs()) == 0 {
		fmt.Fprintln(out, "  no PGs")
		return
	}
	fmt.Fprintf(out, "%s\n", cliHeaderStyle.Render(fmt.Sprintf("%-10s %-18s %-8s %-24s", "PG", "STATE", "VERSION", "OSDs")))

	poolIDs := make([]int, 0, len(response.GetPgs()))
	for poolID := range response.GetPgs() {
		poolIDs = append(poolIDs, int(poolID))
	}
	sort.Ints(poolIDs)
	for _, poolID := range poolIDs {
		pool := response.GetPgs()[int32(poolID)]
		if pool == nil {
			continue
		}
		pgs := append([]*msg.PGInfo(nil), pool.GetPi()...)
		sort.Slice(pgs, func(i, j int) bool { return pgs[i].GetPgid() < pgs[j].GetPgid() })
		for _, pg := range pgs {
			fmt.Fprintf(out, "%-10s %-18s %-8d %-24s\n", fmt.Sprintf("%d.%d", poolID, pg.GetPgid()), pgStateName(pg.GetState()), pg.GetVersion(), int32List(pg.GetOsdid()))
		}
	}
}

func printCLIClusterMap(out io.Writer, clusterMap *msg.GetClusterMapResponse, detail bool) {
	if clusterMap == nil {
		fmt.Fprintln(out, cliBadStyle.Render("cluster map is empty"))
		return
	}
	if clusterMap.GetGomResponse() != nil {
		printCLIOSDs(out, clusterMap.GetGomResponse().GetOsds(), detail)
	}
	if clusterMap.GetGpmResponse() != nil {
		printCLIPGs(out, clusterMap.GetGpmResponse())
	}
}

func boolWord(value bool) string {
	if value {
		return cliGoodStyle.Render("yes")
	}
	return cliBadStyle.Render("no")
}

func int32List(values []int32) string {
	parts := make([]string, len(values))
	for i, value := range values {
		parts[i] = fmt.Sprintf("%d", value)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func pgStateName(state int32) string {
	switch state {
	case 1:
		return "creating"
	case 2:
		return "active"
	case 4:
		return "undersize"
	case 8:
		return "down"
	case 16:
		return "remapped"
	case 1 | 4:
		return "creating+undersize"
	case 1 | 8:
		return "creating+down"
	case 4 | 16:
		return "undersize+remapped"
	case 8 | 16:
		return "down+remapped"
	default:
		return fmt.Sprintf("unknown(%d)", state)
	}
}

func printStatistics(out io.Writer, status *msg.GetClusterStatusResponse) {
	if status == nil {
		return
	}
	fmt.Fprintf(out, "  statistics:\n")
	fmt.Fprintf(out, "    client read : %d bytes/s, %d IOPS\n", status.GetCliReadBytes(), status.GetCliReadIops())
	fmt.Fprintf(out, "    client write: %d bytes/s, %d IOPS\n", status.GetCliWriteBytes(), status.GetCliWriteIops())
	fmt.Fprintf(out, "    recovery    : %d bytes/s, %d objects/s\n", status.GetRecoveryBytes(), status.GetRecoveryObjPs())
}

func printReplicaCounts(out io.Writer, response *msg.GetPgOsdInfoResponse) {
	type placement struct {
		osd  int32
		core uint32
	}
	counts := make(map[placement]int)
	for _, pool := range response.GetPools() {
		for _, pg := range pool.GetPgs() {
			for _, osd := range pg.GetOsdid() {
				counts[placement{osd, pg.GetCoreindex()}]++
			}
		}
	}
	keys := make([]placement, 0, len(counts))
	for key := range counts {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].osd == keys[j].osd {
			return keys[i].core < keys[j].core
		}
		return keys[i].osd < keys[j].osd
	})
	fmt.Fprintf(out, "%-10s %-10s %s\n", "OSD", "CORE", "REPLICAS")
	for _, key := range keys {
		fmt.Fprintf(out, "%-10d %-10d %d\n", key.osd, key.core, counts[key])
	}
}
