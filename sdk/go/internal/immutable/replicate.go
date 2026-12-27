package immutable

import (
	"fmt"

	"omnistorage/sdk/go/internal/ec"
	"omnistorage/sdk/go/internal/routing"
)

func ValidateTargets(targets []routing.Target) error {
	if len(targets) != 0 && targets[0].Erasure != (ec.Scheme{}) {
		return ValidateErasureTargets(targets[0].Erasure, targets)
	}
	if len(targets) == 0 || len(targets) > 3 {
		return fmt.Errorf("invalid immutable replica count: %d", len(targets))
	}
	configured := targets[0].ImmutableCopies
	acks := targets[0].ImmutableWriteAcks
	if acks != 0 && acks != configured && !(configured == 3 && acks == 2) {
		return fmt.Errorf("invalid immutable write policy: %d/%d", acks, configured)
	}
	required := configured
	if configured == 0 {
		required = 3
	}
	if uint32(len(targets)) != required {
		return fmt.Errorf("immutable placement requires %d replicas, found %d", required, len(targets))
	}
	seen := make(map[int32]bool, len(targets))
	for _, target := range targets {
		if !target.Immutable || target.PoolID != targets[0].PoolID || target.PGID != targets[0].PGID || target.Epoch() != targets[0].Epoch() ||
			target.Erasure != (ec.Scheme{}) || target.ImmutableCopies != configured || target.ImmutableWriteAcks != acks || target.OSDID <= 0 || seen[target.OSDID] {
			return fmt.Errorf("invalid immutable placement for pool %d PG %d", targets[0].PoolID, targets[0].PGID)
		}
		seen[target.OSDID] = true
	}
	return nil
}
