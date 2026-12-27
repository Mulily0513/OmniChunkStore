package immutable

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"omnistorage/sdk/go/internal/health"
	"omnistorage/sdk/go/internal/routing"
)

type HedgeBudget struct {
	Delay    time.Duration
	Limit    int32
	PerOSD   int
	OnLaunch func()
	OnWin    func()
	active   int32
	workers  sync.WaitGroup
	mu       sync.Mutex
	perOSD   map[int32]int
}

func (budget *HedgeBudget) Admit() bool {
	for {
		active := atomic.LoadInt32(&budget.active)
		if active >= budget.Limit {
			return false
		}
		if atomic.CompareAndSwapInt32(&budget.active, active, active+1) {
			return true
		}
	}
}

func (budget *HedgeBudget) Wait() { budget.workers.Wait() }

func (budget *HedgeBudget) admitOSD(osd int32) bool {
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if budget.perOSD[osd] >= budget.PerOSD {
		return false
	}
	if budget.perOSD == nil {
		budget.perOSD = make(map[int32]int)
	}
	budget.perOSD[osd]++
	return true
}

func (budget *HedgeBudget) releaseOSD(osd int32) {
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if budget.perOSD[osd] == 1 {
		delete(budget.perOSD, osd)
	} else {
		budget.perOSD[osd]--
	}
}

type ReadResult interface {
	Close()
}

type hedgeResult struct {
	reply  ReadResult
	err    error
	backup bool
}

// HedgedReply owns an admitted budget slot. Each successful call transfers an
// independently owned result. Only the winner is transferred to the caller.
func HedgedReply(ctx context.Context, policy *ReadPolicy, targets []routing.Target, tracker *health.Tracker,
	length uint64, budget *HedgeBudget, call func(context.Context, routing.Target) (ReadResult, error)) (ReadResult, int, error) {
	pending := int32(1)
	release := func() {
		if atomic.AddInt32(&pending, -1) == 0 {
			atomic.AddInt32(&budget.active, -1)
		}
	}
	defer release()
	if err := ValidateTargets(targets); err != nil {
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	now := time.Now()
	policy.Rank(targets, tracker, now)
	var seen, skipped uint64
	var failed error
	sent, running := 0, 0
	var primary int32
	race, cancel := context.WithCancel(ctx)
	defer cancel()
	completed := make(chan hedgeResult)
	launch := func(index int, backup bool) bool {
		target := targets[index]
		if backup && (len(target.Endpoints) == 0 || !budget.admitOSD(target.OSDID)) {
			return false
		}
		request, admitted := tracker.Begin(target.OSDID, health.Read, length, time.Now(), false)
		if !admitted {
			if backup {
				budget.releaseOSD(target.OSDID)
			}
			skipped |= uint64(1) << index
			return false
		}
		seen |= uint64(1) << index
		atomic.AddInt32(&pending, 1)
		budget.workers.Add(1)
		sent++
		running++
		policy.observeAttempt(sent, backup)
		if backup && budget.OnLaunch != nil {
			budget.OnLaunch()
		}
		go func() {
			defer budget.workers.Done()
			defer release()
			if backup {
				defer budget.releaseOSD(target.OSDID)
			}
			reply, err := call(race, target)
			request.Finish(time.Now(), HealthOutcome(race, err))
			select {
			case completed <- hedgeResult{reply: reply, err: err, backup: backup}:
			case <-race.Done():
				if err == nil {
					reply.Close()
				}
			}
		}()
		return true
	}
	for index := range targets {
		if launch(index, false) {
			primary = targets[index].OSDID
			break
		}
	}
	var timer *time.Timer
	var alarm <-chan time.Time
	if running != 0 {
		delay := budget.Delay
		if delay == 0 {
			delay = 2 * tracker.Snapshot(primary, now).ReadLatency
			if delay < 2*time.Millisecond {
				delay = 2 * time.Millisecond
			}
		}
		timer = time.NewTimer(delay)
		defer timer.Stop()
		alarm = timer.C
	}
	for running != 0 {
		select {
		case <-ctx.Done():
			return nil, retryCount(sent), ctx.Err()
		case <-alarm:
			alarm = nil
			for index := range targets {
				if (seen|skipped)&(uint64(1)<<index) == 0 && launch(index, true) {
					break
				}
			}
		case result := <-completed:
			running--
			if result.err == nil {
				if err := ctx.Err(); err != nil {
					result.reply.Close()
					return nil, retryCount(sent), err
				}
				if result.backup && budget.OnWin != nil {
					budget.OnWin()
				}
				return result.reply, retryCount(sent), nil
			}
			failed = preferReadError(failed, result.err)
		}
	}
	return policy.readSequential(ctx, targets, tracker, length, seen, sent, failed, call)
}
