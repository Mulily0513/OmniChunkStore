package immutable

import (
	"context"
	"errors"
	"sync"
	"time"
)

type IDRange struct {
	Start, End uint64
}

type ChunkIDAllocator struct {
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	request func(context.Context) (IDRange, error)
	timeout time.Duration
	current IDRange
	spare   IDRange
	next    uint64
	lastEnd uint64
	fill    chan struct{}
	lastErr error
	retryAt time.Time
	closed  bool
}

func NewChunkIDAllocator(timeout time.Duration, request func(context.Context) (IDRange, error)) *ChunkIDAllocator {
	ctx, cancel := context.WithCancel(context.Background())
	return &ChunkIDAllocator{ctx: ctx, cancel: cancel, timeout: timeout, request: request}
}

func (a *ChunkIDAllocator) Next(ctx context.Context) (uint64, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		a.mu.Lock()
		if a.closed {
			a.mu.Unlock()
			return 0, context.Canceled
		}
		if a.next == 0 && a.spare.Start != 0 {
			a.current, a.next, a.spare = a.spare, a.spare.Start, IDRange{}
		}
		if id := a.next; id != 0 {
			if id == a.current.End {
				a.next = 0
			} else {
				a.next++
			}
			used := id - a.current.Start + 1
			size := a.current.End - a.current.Start + 1
			if used >= size-size/5 {
				a.startFill()
			}
			a.mu.Unlock()
			return id, nil
		}
		a.startFill()
		fill, err := a.fill, a.lastErr
		a.mu.Unlock()
		if fill == nil {
			return 0, err
		}
		select {
		case <-fill:
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-a.ctx.Done():
			return 0, a.ctx.Err()
		}
	}
}

func (a *ChunkIDAllocator) startFill() {
	if a.fill != nil || a.spare.Start != 0 || (!a.retryAt.IsZero() && time.Now().Before(a.retryAt)) {
		return
	}
	a.fill = make(chan struct{})
	go func() {
		ctx, cancel := context.WithTimeout(a.ctx, a.timeout)
		defer cancel()
		ids, err := a.request(ctx)
		a.mu.Lock()
		defer a.mu.Unlock()
		if err == nil && (ids.Start == 0 || ids.End < ids.Start || ids.Start <= a.lastEnd) {
			err = errors.New("monitor returned an invalid or overlapping chunk ID range")
		}
		a.lastErr = err
		if err == nil {
			a.spare, a.lastEnd = ids, ids.End
			a.retryAt = time.Time{}
		} else {
			a.retryAt = time.Now().Add(100 * time.Millisecond)
		}
		close(a.fill)
		a.fill = nil
	}()
}

func (a *ChunkIDAllocator) Close() {
	a.mu.Lock()
	a.closed = true
	a.cancel()
	fill := a.fill
	a.mu.Unlock()
	if fill != nil {
		<-fill
	}
}
