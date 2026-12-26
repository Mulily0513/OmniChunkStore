package immutable

import (
	"fmt"

	"omnistorage/sdk/go/internal/routing"
)

const Epoch = 1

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
