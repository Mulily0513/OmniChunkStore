package placement

import "errors"

type immutableDecisionState uint8

const (
	immutableReserved immutableDecisionState = iota + 1
	immutableCommitted
	immutableDeleted
	immutableDeleting
)

type immutableDecision struct {
	Epoch                 uint64
	Size                  uint32
	Digest                [32]byte
	State                 immutableDecisionState
	PendingRepair         []int32 `json:",omitempty"`
	PendingDelete         []int32 `json:",omitempty"`
	DurableReplicaHandoff bool    `json:",omitempty"`
}

func (decision immutableDecision) beginDelete(members []int32) (immutableDecision, error) {
	if decision.State == immutableDeleting || decision.State == immutableDeleted {
		return decision, nil
	}
	if decision.Epoch == 0 || len(members) == 0 {
		return decision, errors.New("immutable deletion requires a placement")
	}
	seen := make(map[int32]bool, len(members))
	for _, member := range members {
		if member <= 0 || seen[member] {
			return decision, errors.New("invalid immutable deletion member")
		}
		seen[member] = true
	}
	decision.State = immutableDeleting
	decision.PendingRepair = nil
	decision.DurableReplicaHandoff = false
	decision.PendingDelete = append([]int32(nil), members...)
	return decision, nil
}

func (decision immutableDecision) acknowledgeDelete(member int32) immutableDecision {
	if decision.State != immutableDeleting {
		return decision
	}
	for index, pending := range decision.PendingDelete {
		if member == pending {
			decision.PendingDelete = append(append([]int32(nil), decision.PendingDelete[:index]...), decision.PendingDelete[index+1:]...)
			if len(decision.PendingDelete) == 0 {
				decision.State = immutableDeleted
			}
			break
		}
	}
	return decision
}

func (decision immutableDecision) commit(epoch uint64, members, receipts []int32) (immutableDecision, error) {
	return decision.commitWithMinimum(epoch, members, receipts, len(members))
}

func (decision immutableDecision) commitWithMinimum(epoch uint64, members, receipts []int32, minimum int) (immutableDecision, error) {
	if epoch == 0 || decision.Epoch != epoch {
		return decision, errors.New("stale immutable placement epoch")
	}
	if decision.State != immutableReserved && decision.State != immutableCommitted {
		return decision, errors.New("immutable decision cannot be committed")
	}
	if decision.State == immutableCommitted {
		return decision, nil
	}
	if minimum < 1 || minimum > len(members) || len(receipts) < minimum {
		return decision, errors.New("insufficient immutable replica receipts")
	}
	pending := make(map[int32]struct{}, len(members))
	for _, member := range members {
		if _, duplicate := pending[member]; member <= 0 || duplicate {
			return decision, errors.New("invalid immutable placement member")
		}
		pending[member] = struct{}{}
	}
	for _, receipt := range receipts {
		if _, ok := pending[receipt]; !ok {
			return decision, errors.New("duplicate or foreign immutable receipt")
		}
		delete(pending, receipt)
	}
	decision.State = immutableCommitted
	decision.PendingRepair = nil
	for _, member := range members {
		if _, missing := pending[member]; missing {
			decision.PendingRepair = append(decision.PendingRepair, member)
		}
	}
	return decision, nil
}
