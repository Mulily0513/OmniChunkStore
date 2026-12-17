package cluster

import (
	"testing"
	"time"

	msg "monitor/transport/protocol/generated"
)

func TestObservedOSDIORates(t *testing.T) {
	var state Cluster
	start := time.Now()
	observe := func(disk, startup string, at int, progress, bytes, ops uint64) {
		state.ObserveOSDIO(disk, &msg.OSDStatusReply{
			Ready: true, StartupId: startup,
			Shards: []*msg.OSDShardStatus{{Progress: progress}},
			CumulativeIo: &msg.DataStatistics{
				ReadIos: ops, WriteIos: 2 * ops, ReadBytes: bytes, WriteBytes: 2 * bytes,
			},
		}, start.Add(time.Duration(at)*time.Second))
	}
	check := func(at int, bytes, ops uint64) {
		t.Helper()
		want := ioCounters{readBytes: bytes, writeBytes: 2 * bytes, readOps: ops, writeOps: 2 * ops}
		if got := state.clusterIORates(start.Add(time.Duration(at) * time.Second)); got != want {
			t.Fatalf("at %ds: rates %+v, want %+v", at, got, want)
		}
	}
	observe("disk-a", "first", 0, 1, 2000, 20)
	observe("disk-b", "first", 0, 1, 8000, 80)
	check(0, 0, 0)
	observe("disk-a", "first", 2, 3, 2400, 24)
	observe("disk-b", "first", 2, 3, 8200, 82)
	check(2, 300, 3)
	observe("disk-a", "first", 3, 3, 2400, 24)
	observe("disk-a", "first", 4, 4, 2300, 23)
	check(4, 300, 3)
	observe("disk-a", "first", 5, 6, 3300, 33)
	check(5, 400, 4)
	observe("disk-a", "restart", 6, 1, 10, 1)
	check(6, 100, 1)
	observe("disk-a", "restart", 8, 3, 410, 5)
	check(8, 300, 3)
	observe("disk-a", "restart", 10, 5, 410, 5)
	check(10, 100, 1)
	check(13, 0, 0)
}
