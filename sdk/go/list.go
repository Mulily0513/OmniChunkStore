package omnistore

import (
	"context"

	"omnistorage/sdk/go/internal/immutable"
	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/transport"
)

func (c *client) listChunks(ctx context.Context, poolID uint64, prefix, marker string, limit uint32) ([]ChunkEntry, bool, string, error) {
	var next string
	var entries []ChunkEntry
	err := c.observeRequest(ctx, "list", 0, nil, func(ctx context.Context, retries *int) error {
		var page *datapb.ListReply
		list := c.observeRPC("list", func(ctx context.Context, target routing.Target) error {
			request := &datapb.ListRequest{
				PoolId: poolID, PgId: target.PGID, Prefix: []byte(prefix), Marker: []byte(marker), Limit: limit,
				Traceparent: traceparent(ctx),
			}
			if target.Immutable {
				request.ImmutableEpoch = immutable.Epoch
			}
			response := &datapb.ListReply{}
			if err := c.transport.CallProto(ctx, target.Endpoints, dataRPCService, "process_list", request, response); err != nil {
				return err
			}
			page = response
			return readStateError("list", target, response.GetState())
		})
		made := 0
		return transport.Do(ctx, c.attempts, func(ctx context.Context) error {
			if made > 0 {
				*retries += 1
			}
			made++
			var targets [][]routing.Target
			err := c.observeStage(ctx, "list", "placement", func(ctx context.Context) error {
				var err error
				targets, err = c.routing.ListPGs(ctx, poolID)
				return err
			})
			if err != nil {
				if transport.ShouldRetry(err) {
					c.routing.Invalidate(poolID)
				}
				return err
			}
			pages := make([]*datapb.ListReply, 0, len(targets))
			for _, replicas := range targets {
				if len(replicas) == 1 && !replicas[0].Immutable {
					err = list(ctx, replicas[0])
				} else {
					var count int
					count, err = immutable.FirstReply(ctx, replicas, list)
					*retries += count
				}
				if err != nil {
					c.routing.Invalidate(poolID)
					return err
				}
				pages = append(pages, page)
			}
			merged, nextMarker, err := mergeListPages(pages, marker, limit)
			if err != nil {
				return err
			}
			entries = make([]ChunkEntry, 0, len(merged))
			for _, entry := range merged {
				entries = append(entries, ChunkEntry{ChunkID: string(entry.GetObjectName()), Size: entry.GetSize_()})
			}
			next = nextMarker
			return nil
		})
	})
	return entries, next != "", next, err
}
