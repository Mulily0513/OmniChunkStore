package immutable

import (
	"context"
	"sync"
	"time"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

type Chaser struct {
	mu     sync.Mutex
	closed bool
	done   chan struct{}
	cancel context.CancelFunc
}

func (chaser *Chaser) start(routes *routing.Client, dataRPC *transport.DataRPC, pool, pg, epoch uint64, object string, payload []byte, digest [32]byte, size uint32) {
	chaser.tryStart(payload, func(ctx context.Context, owned []byte) {
		for attempt := 0; attempt < 2; attempt++ {
			decision, err := routes.QueryImmutableDecision(ctx, pool, pg, epoch, object)
			if err != nil || !confirmsHandoff(decision, digest, size) {
				return
			}
			routes.Invalidate(pool)
			targets, err := routes.ResolveImmutableReplicas(ctx, pool, object)
			if err != nil || len(targets) == 0 || targets[0].PGID != pg {
				return
			}
			if err := replicateWithRepair(ctx, dataRPC, targets, epoch, object, owned, digest, size, datapb.ImmutableReplicaRequest_CLIENT_PUBLISH, true); err == nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	})
}

func (chaser *Chaser) tryStart(payload []byte, chase func(context.Context, []byte)) bool {
	chaser.mu.Lock()
	defer chaser.mu.Unlock()
	if chaser.closed || chaser.done != nil {
		return false
	}
	owned := append([]byte(nil), payload...)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	done := make(chan struct{})
	chaser.done, chaser.cancel = done, cancel
	go func() {
		defer func() {
			cancel()
			chaser.mu.Lock()
			close(done)
			chaser.done, chaser.cancel = nil, nil
			chaser.mu.Unlock()
		}()
		chase(ctx, owned)
	}()
	return true
}

func (chaser *Chaser) Close() {
	chaser.mu.Lock()
	chaser.closed = true
	done := chaser.done
	if chaser.cancel != nil {
		chaser.cancel()
	}
	chaser.mu.Unlock()
	if done != nil {
		<-done
	}
}
