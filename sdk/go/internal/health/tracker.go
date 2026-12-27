package health

import (
	"sync"
	"sync/atomic"
	"time"
)

type State uint8

const (
	Healthy State = iota
	Degraded
	Probing
	Isolated
)

type Outcome uint8

const (
	Neutral Outcome = iota
	Success
	Failure
	Timeout
)

type Operation uint8

const (
	Read Operation = iota
	Write
)

const (
	failureLimit = 3
	cooldown     = 2 * time.Second
	retention    = 5 * time.Minute
)

type Snapshot struct {
	State        State
	ProbeDue     bool
	Inflight     uint32
	Bytes        uint64
	ReadLatency  time.Duration
	WriteLatency time.Duration
	Failures     uint32
	Timeouts     uint64
	LastSuccess  time.Time
}

type node struct {
	mu       sync.Mutex
	stats    Snapshot
	lastUsed time.Time
	retryAt  time.Time
	lastRead time.Time
	fallback bool
	retired  bool
}

type Tracker struct {
	nextSweep int64
	nodes     sync.Map
}

func (t *Tracker) Snapshot(osd int32, now time.Time) Snapshot {
	value, ok := t.nodes.Load(osd)
	if !ok {
		return Snapshot{}
	}
	node := value.(*node)
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.snapshot(now)
}

func (t *Tracker) Visit(now time.Time, visit func(int32, Snapshot)) {
	t.nodes.Range(func(key, value interface{}) bool {
		node := value.(*node)
		node.mu.Lock()
		visible := !node.retired && (node.stats.Inflight != 0 || now.Sub(node.lastUsed) < retention)
		stats := node.snapshot(now)
		node.mu.Unlock()
		if visible {
			visit(key.(int32), stats)
		}
		return true
	})
}

func (node *node) snapshot(now time.Time) Snapshot {
	stats := node.stats
	if stats.State == Isolated && !now.Before(node.retryAt) {
		stats.ProbeDue = true
	}
	if now.Sub(node.lastRead) >= 30*time.Second {
		stats.ReadLatency = 0
	}
	return stats
}

type Request struct {
	node     *node
	started  time.Time
	bytes    uint64
	op       Operation
	probe    bool
	fallback bool
}

func (t *Tracker) Begin(osd int32, op Operation, bytes uint64, now time.Time, force bool) (Request, bool) {
	return t.begin(osd, op, bytes, now, force, false)
}

func (t *Tracker) BeginRequired(osd int32, op Operation, bytes uint64, now time.Time) Request {
	request, _ := t.begin(osd, op, bytes, now, true, true)
	return request
}

func (t *Tracker) begin(osd int32, op Operation, bytes uint64, now time.Time, force, required bool) (Request, bool) {
	t.sweep(now)
	for {
		value, ok := t.nodes.Load(osd)
		if !ok {
			value, _ = t.nodes.LoadOrStore(osd, &node{lastUsed: now})
		}
		node := value.(*node)
		node.mu.Lock()
		if node.retired {
			node.mu.Unlock()
			continue
		}
		state := node.stats.State
		fallback := !required && force && op == Read && state == Isolated && now.Before(node.retryAt)
		if !required && force && op == Read && (state == Probing || (fallback && node.fallback)) {
			node.mu.Unlock()
			return Request{}, false
		}
		if !force && (state == Probing || (state == Isolated && now.Before(node.retryAt))) {
			node.mu.Unlock()
			return Request{}, false
		}
		probe := state == Isolated && !now.Before(node.retryAt)
		if probe {
			node.stats.State = Probing
		}
		if fallback {
			node.fallback = true
		}
		node.stats.Inflight++
		node.stats.Bytes += bytes
		node.lastUsed = now
		node.mu.Unlock()
		return Request{node: node, started: now, bytes: bytes, op: op, probe: probe, fallback: fallback}, true
	}
}

func (r Request) Finish(now time.Time, outcome Outcome) {
	node := r.node
	node.mu.Lock()
	defer node.mu.Unlock()
	stats := &node.stats
	stats.Inflight--
	stats.Bytes -= r.bytes
	if r.fallback {
		node.fallback = false
	}
	node.lastUsed = now
	state := stats.State
	switch outcome {
	case Success:
		elapsed := now.Sub(r.started)
		latency := &stats.ReadLatency
		if r.op == Write {
			latency = &stats.WriteLatency
		} else {
			if now.Sub(node.lastRead) >= 30*time.Second {
				*latency = 0
			}
			node.lastRead = now
		}
		if *latency == 0 {
			*latency = elapsed
		} else {
			*latency += (elapsed - *latency) / 8
		}
		stats.LastSuccess = now
		if r.probe || (state != Isolated && state != Probing) {
			stats.Failures = 0
			stats.State = Healthy
		}
	case Failure, Timeout:
		if outcome == Timeout {
			stats.Timeouts++
		}
		if stats.Failures < failureLimit {
			stats.Failures++
		}
		if state == Probing && !r.probe {
			return
		}
		if stats.Failures >= failureLimit || r.probe {
			stats.State = Isolated
			node.retryAt = now.Add(cooldown)
		} else {
			stats.State = Degraded
		}
	default:
		if r.probe {
			stats.State = Isolated
			node.retryAt = now.Add(cooldown)
		}
	}
}

func (t *Tracker) sweep(now time.Time) {
	next := atomic.LoadInt64(&t.nextSweep)
	if next > now.UnixNano() || !atomic.CompareAndSwapInt64(&t.nextSweep, next, now.Add(retention).UnixNano()) {
		return
	}
	t.nodes.Range(func(key, value interface{}) bool {
		node := value.(*node)
		node.mu.Lock()
		if node.stats.Inflight == 0 && now.Sub(node.lastUsed) >= retention {
			node.retired = true
			t.nodes.Delete(key)
		}
		node.mu.Unlock()
		return true
	})
}
