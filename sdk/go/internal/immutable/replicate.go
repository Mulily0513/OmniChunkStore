package immutable

import (
	"context"
	"errors"
	"fmt"

	"omnistorage/sdk/go/internal/routing"
	"omnistorage/sdk/go/internal/status"
)

const Epoch = 1

func FirstReply(ctx context.Context, targets []routing.Target, call func(context.Context, routing.Target) error) (int, error) {
	if err := ValidateTargets(targets); err != nil {
		return 0, err
	}
	var failure error
	var retries int
	for index, target := range targets {
		if err := ctx.Err(); err != nil {
			return retries, err
		}
		retries = index
		err := call(ctx, target)
		if err == nil {
			return retries, nil
		}
		var wire *status.StatusError
		if failure == nil || (errors.As(failure, &wire) && wire.Status == status.StatusNotFound) || errors.Is(err, status.ErrCorrupt) {
			failure = err
		}
	}
	if err := ctx.Err(); err != nil {
		return retries, err
	}
	return retries, failure
}

func ValidateTargets(targets []routing.Target) error {
	if len(targets) != 3 {
		return fmt.Errorf("immutable placement requires exactly three replicas")
	}
	seen := make(map[int32]bool, len(targets))
	for _, target := range targets {
		if !target.Immutable || target.PoolID != targets[0].PoolID || target.PGID != targets[0].PGID ||
			target.OSDID <= 0 || seen[target.OSDID] {
			return fmt.Errorf("invalid immutable placement for pool %d PG %d", targets[0].PoolID, targets[0].PGID)
		}
		seen[target.OSDID] = true
	}
	return nil
}
