package cluster

import (
	"context"
	"sync"
	"time"

	"monitor/observability"
	msg "monitor/transport/protocol/generated"
)

const osdIOFreshness = 10 * time.Second

type ioCounters struct {
	readBytes, writeBytes, readOps, writeOps uint64
}

type osdIOSample struct {
	startupID string
	progress  uint64
	measured  time.Time
	counters  ioCounters
	rates     ioCounters
}

type clusterIO struct {
	mutex   sync.Mutex
	samples map[string]osdIOSample
}

func (c *Cluster) ObserveOSDIO(uuid string, status *msg.OSDStatusReply, now time.Time) {
	counters := status.GetCumulativeIo()
	if uuid == "" || !status.GetReady() || status.GetStartupId() == "" || counters == nil {
		return
	}
	var progress uint64
	for _, shard := range status.GetShards() {
		progress += shard.GetProgress()
	}
	if progress == 0 {
		return
	}
	sample := osdIOSample{
		startupID: status.GetStartupId(), progress: progress, measured: now,
		counters: ioCounters{counters.GetReadBytes(), counters.GetWriteBytes(), counters.GetReadIos(), counters.GetWriteIos()},
	}
	c.ios.mutex.Lock()
	defer c.ios.mutex.Unlock()
	prev, exists := c.ios.samples[uuid]
	if exists && !now.After(prev.measured) {
		return
	}
	if exists && sample.startupID == prev.startupID {
		old, next := prev.counters, sample.counters
		elapsed := now.Sub(prev.measured).Milliseconds()
		if sample.progress <= prev.progress || elapsed == 0 || next.readBytes < old.readBytes ||
			next.writeBytes < old.writeBytes || next.readOps < old.readOps || next.writeOps < old.writeOps {
			return
		}
		ms := uint64(elapsed)
		sample.rates = ioCounters{
			(next.readBytes - old.readBytes) * 1000 / ms,
			(next.writeBytes - old.writeBytes) * 1000 / ms,
			(next.readOps - old.readOps) * 1000 / ms,
			(next.writeOps - old.writeOps) * 1000 / ms,
		}
	}
	if c.ios.samples == nil {
		c.ios.samples = make(map[string]osdIOSample)
	}
	c.ios.samples[uuid] = sample
}

func (c *Cluster) clusterIORates(now time.Time) ioCounters {
	c.ios.mutex.Lock()
	defer c.ios.mutex.Unlock()
	var total ioCounters
	for _, sample := range c.ios.samples {
		if now.Sub(sample.measured) > osdIOFreshness {
			continue
		}
		total.readBytes += sample.rates.readBytes
		total.writeBytes += sample.rates.writeBytes
		total.readOps += sample.rates.readOps
		total.writeOps += sample.rates.writeOps
	}
	return total
}

func (c *Cluster) ExportClusterStatus() (readBytes, writeBytes, readIOPS, writeIOPS uint64) {
	io := c.clusterIORates(time.Now())
	return io.readBytes, io.writeBytes, io.readOps, io.writeOps
}

func (c *Cluster) UpdateClusterIos(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			io := c.clusterIORates(now)
			status := PrintStatus(io.readBytes, io.writeBytes, io.readOps, io.writeOps, 0, 0)
			observability.Info(ctx, "cluster status: ", status)
		}
	}
}
