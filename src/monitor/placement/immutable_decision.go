package placement

import "errors"

type immutableDecisionState uint8

const (
	immutableReserved immutableDecisionState = iota + 1
	immutableCommitted
	immutableDeleted
)

type immutableDecision struct {
	Epoch  uint64
	Size   uint32
	Digest [32]byte
	State  immutableDecisionState
}

func (decision immutableDecision) commit(epoch uint64, members, receipts []int32) (immutableDecision, error) {
	if epoch == 0 || decision.Epoch != epoch {
		return decision, errors.New("stale immutable placement epoch")
	}
	if decision.State != immutableReserved && decision.State != immutableCommitted {
		return decision, errors.New("immutable decision cannot be committed")
	}
	if decision.State == immutableCommitted {
		return decision, nil
	}
	if len(members) == 0 || len(members) != len(receipts) {
		return decision, errors.New("commit requires every immutable member")
	}
	pending := make(map[int32]struct{}, len(members))
	for _, member := range members {
		pending[member] = struct{}{}
	}
	for _, receipt := range receipts {
		if _, ok := pending[receipt]; !ok {
			return decision, errors.New("duplicate or foreign immutable receipt")
		}
		delete(pending, receipt)
	}
	decision.State = immutableCommitted
	return decision, nil
}
