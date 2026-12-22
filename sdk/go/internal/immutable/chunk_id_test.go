package immutable

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestChunkIDAllocatorConcurrent(t *testing.T) {
	var high atomic.Uint64
	source := func(context.Context) (IDRange, error) {
		end := high.Add(20)
		return IDRange{end - 19, end}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ids := make(chan uint64, 1600)
	var workers sync.WaitGroup
	for client := 0; client < 4; client++ {
		allocator := NewChunkIDAllocator(time.Second, source)
		defer allocator.Close()
		for worker := 0; worker < 10; worker++ {
			workers.Add(1)
			go func() {
				defer workers.Done()
				for index := 0; index < 40; index++ {
					id, err := allocator.Next(ctx)
					if err != nil {
						t.Error(err)
						return
					}
					ids <- id
				}
			}()
		}
	}
	workers.Wait()
	close(ids)
	seen := map[uint64]bool{}
	for id := range ids {
		if id == 0 || id > high.Load() || seen[id] {
			t.Fatalf("invalid or duplicate ID %d", id)
		}
		seen[id] = true
	}
	if len(seen) != 1600 {
		t.Fatalf("got %d IDs, want 1600", len(seen))
	}
}

func TestChunkIDPrefetchAndClose(t *testing.T) {
	var calls atomic.Int32
	prefetch := make(chan struct{})
	allocator := NewChunkIDAllocator(time.Second, func(ctx context.Context) (IDRange, error) {
		if calls.Add(1) == 1 {
			return IDRange{math.MaxUint64 - 4, math.MaxUint64}, nil
		}
		close(prefetch)
		<-ctx.Done()
		return IDRange{}, ctx.Err()
	})
	defer allocator.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for offset := uint64(0); offset < 4; offset++ {
		if id, err := allocator.Next(ctx); err != nil || id != math.MaxUint64-4+offset {
			t.Fatalf("id=%d err=%v", id, err)
		}
	}
	select {
	case <-prefetch:
	case <-ctx.Done():
		t.Fatal("prefetch did not start at 80%")
	}
	if id, err := allocator.Next(ctx); err != nil || id != math.MaxUint64 {
		t.Fatalf("id=%d err=%v", id, err)
	}
	caller, stop := context.WithCancel(ctx)
	stop()
	if _, err := allocator.Next(caller); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller: %v", err)
	}
	allocator.Close()
	if id, err := allocator.Next(ctx); id != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("closed allocator: id=%d err=%v", id, err)
	}
}

func BenchmarkChunkIDAllocatorLocal(b *testing.B) {
	for _, mode := range []string{"serial", "parallel"} {
		b.Run(mode, func(b *testing.B) {
			allocator := NewChunkIDAllocator(time.Second, func(context.Context) (IDRange, error) {
				return IDRange{1, math.MaxUint64}, nil
			})
			defer allocator.Close()
			ctx := context.Background()
			if _, err := allocator.Next(ctx); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			if mode == "parallel" {
				b.RunParallel(func(worker *testing.PB) {
					for worker.Next() {
						if _, err := allocator.Next(ctx); err != nil {
							b.Error(err)
							return
						}
					}
				})
			} else {
				for b.Loop() {
					if _, err := allocator.Next(ctx); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkChunkIDAllocatorPrefetchedSwitch(b *testing.B) {
	allocator := NewChunkIDAllocator(time.Second, nil)
	defer allocator.Close()
	ctx := context.Background()
	const rangeSize = 65536
	var end uint64
	b.ReportAllocs()
	for b.Loop() {
		allocator.next = 0
		allocator.spare = IDRange{Start: end + 1, End: end + rangeSize}
		if id, err := allocator.Next(ctx); err != nil || id != end+1 {
			b.Fatalf("switch got %d: %v", id, err)
		}
		end += rangeSize
	}
}

func TestChunkIDAllocationSurvivesPrefetchFailureAndSDKRestart(t *testing.T) {
	var calls atomic.Int32
	outage := errors.New("Monitor unavailable")
	source := func(context.Context) (IDRange, error) {
		switch calls.Add(1) {
		case 1:
			return IDRange{1, 5}, nil
		case 2:
			return IDRange{}, outage
		case 3:
			return IDRange{6, 10}, nil
		default:
			return IDRange{11, 15}, nil
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	first := NewChunkIDAllocator(time.Second, source)
	defer first.Close()
	for expected := uint64(1); expected <= 5; expected++ {
		if id, err := first.Next(ctx); err != nil || id != expected {
			t.Fatalf("id=%d want=%d err=%v", id, expected, err)
		}
	}
	if id, err := first.Next(ctx); !errors.Is(err, outage) || id != 0 {
		t.Fatalf("empty allocator should fail closed: id=%d err=%v", id, err)
	}
	deadline := time.NewTicker(10 * time.Millisecond)
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-deadline.C:
			id, err := first.Next(ctx)
			if errors.Is(err, outage) {
				continue
			}
			if id != 6 || err != nil {
				t.Fatalf("after Monitor recovery: id=%d err=%v", id, err)
			}
		}
		break
	}
	first.Close()
	second := NewChunkIDAllocator(time.Second, source)
	defer second.Close()
	if id, err := second.Next(ctx); err != nil || id != 11 {
		t.Fatalf("SDK restart reused the old range: id=%d err=%v", id, err)
	}
}
