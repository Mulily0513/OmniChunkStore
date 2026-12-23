package metadata

import (
	"context"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/coreos/etcd/clientv3"
)

const ChunkIDHighWatermarkKey = "/config/chunk_id/high_watermark"
const ChunkIDRangeSize uint64 = 65536
const chunkIDClusterKey = "/config/chunk_id/cluster_id"

var (
	ErrChunkIDWatermark = errors.New("chunk ID high watermark missing or invalid")
	ErrChunkIDExhausted = errors.New("chunk ID space exhausted")
	ErrChunkIDCluster   = errors.New("chunk ID allocator cannot initialize on non-pristine etcd or with a mismatched cluster identity")
)

func (c *EtcdClient) BootstrapChunkIDs(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		state, err := c.client.Txn(ctx).Then(
			clientv3.OpGet(chunkIDClusterKey), clientv3.OpGet(ChunkIDHighWatermarkKey),
		).Commit()
		if err != nil {
			return err
		}
		identity := strconv.FormatUint(state.Header.ClusterId, 16)
		cluster := state.Responses[0].GetResponseRange().Kvs
		watermark := state.Responses[1].GetResponseRange().Kvs
		if len(cluster) != 0 {
			if string(cluster[0].Value) != identity {
				return ErrChunkIDCluster
			}
			if len(watermark) == 0 {
				return ErrChunkIDWatermark
			}
			if _, err := strconv.ParseUint(string(watermark[0].Value), 10, 64); err != nil {
				return ErrChunkIDWatermark
			}
			return nil
		}
		if state.Header.Revision != 1 || len(watermark) != 0 {
			return ErrChunkIDCluster
		}
		commit, err := c.client.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision("\x00"), "=", 0).WithRange("\x00")).Then(
			clientv3.OpPut(chunkIDClusterKey, identity), clientv3.OpPut(ChunkIDHighWatermarkKey, "0"),
		).Commit()
		if err != nil || commit.Succeeded {
			return err
		}
	}
}

func (c *EtcdClient) AllocateChunkIDRange(ctx context.Context) (start, end uint64, err error) {
	if c.fence == nil {
		return 0, 0, ErrFenceLost
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		if c.term != nil && c.term.Err() != nil {
			return 0, 0, ErrFenceLost
		}
		result, err := c.client.Get(ctx, ChunkIDHighWatermarkKey)
		if err != nil {
			return 0, 0, err
		}
		if len(result.Kvs) != 1 {
			return 0, 0, ErrChunkIDWatermark
		}
		watermark := result.Kvs[0]
		high, err := strconv.ParseUint(string(watermark.Value), 10, 64)
		if err != nil {
			return 0, 0, ErrChunkIDWatermark
		}
		if high > math.MaxUint64-ChunkIDRangeSize {
			return 0, 0, ErrChunkIDExhausted
		}
		next := high + ChunkIDRangeSize
		commit, err := c.client.Txn(ctx).If(*c.fence,
			clientv3.Compare(clientv3.ModRevision(ChunkIDHighWatermarkKey), "=", watermark.ModRevision),
		).Then(clientv3.OpPut(ChunkIDHighWatermarkKey, strconv.FormatUint(next, 10))).Commit()
		if err != nil {
			return 0, 0, err
		}
		if commit.Succeeded {
			return high + 1, next, nil
		}
		if _, err := c.ActiveRevision(ctx); err != nil {
			return 0, 0, err
		}
	}
}
