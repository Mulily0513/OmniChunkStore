package model

import (
	"fmt"
	"sort"

	"omnistorage/tests/robustness/history"
)

type ExpectedObject struct {
	ObjectID    string
	Candidates  map[string]uint32
	MayBeAbsent bool
}

// BuildExpected models the current fixed-size, single-worker overwrite workload.
// Overlapping operations and offset writes require a different reference model.
func BuildExpected(operations []history.Operation) (map[string]ExpectedObject, error) {
	ordered := append([]history.Operation(nil), operations...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].StartedAt < ordered[j].StartedAt
	})

	expected := make(map[string]ExpectedObject)
	seeded := make(map[string][]history.Operation)
	last := make(map[string]history.Operation)
	writeSizes := make(map[string]int)
	acknowledged := false
	for _, operation := range ordered {
		if operation.Status == history.Mismatch {
			return nil, fmt.Errorf("recorded integrity failure: %s", operation.ID)
		}
		if previous, ok := last[operation.ObjectID]; ok && (operation.StartedAt < previous.FinishedAt || operation.Worker != previous.Worker) {
			return nil, fmt.Errorf("object %s violates single-worker operation ordering", operation.ObjectID)
		}
		last[operation.ObjectID] = operation
		if _, exists := seeded[operation.ObjectID]; exists || operation.PayloadSeed != nil {
			if _, mixed := expected[operation.ObjectID]; mixed {
				return nil, fmt.Errorf("object %s mixes digest-only and seeded writes", operation.ObjectID)
			}
			seeded[operation.ObjectID] = append(seeded[operation.ObjectID], operation)
			continue
		}
		object, ok := expected[operation.ObjectID]
		if !ok {
			object = ExpectedObject{ObjectID: operation.ObjectID, MayBeAbsent: true, Candidates: make(map[string]uint32)}
		}
		switch operation.Type {
		case "write":
			if size, exists := writeSizes[operation.ObjectID]; operation.Offset != 0 || operation.Size <= 0 || exists && size != operation.Size {
				return nil, fmt.Errorf("write %s is not a fixed-size full overwrite", operation.ID)
			}
			writeSizes[operation.ObjectID] = operation.Size
			switch operation.Status {
			case history.Success:
				acknowledged = true
				object.MayBeAbsent = false
				object.Candidates = map[string]uint32{operation.SHA256: uint32(operation.Size)}
			case history.Unknown:
				object.Candidates[operation.SHA256] = uint32(operation.Size)
			case history.Rejected:
			default:
				return nil, fmt.Errorf("unexpected write outcome for %s: %q", operation.ID, operation.Status)
			}
		case "delete":
			switch operation.Status {
			case history.Success:
				object.Candidates = make(map[string]uint32)
				object.MayBeAbsent = true
			case history.Unknown:
				object.MayBeAbsent = true
			case history.Rejected:
			default:
				return nil, fmt.Errorf("unexpected delete outcome for %s: %q", operation.ID, operation.Status)
			}
		case "read":
			if operation.Status == history.Success {
				size, exists := object.Candidates[operation.SHA256]
				if !exists || operation.Offset != 0 || int(size) != operation.Size || operation.ExpectedSHA256 != "" && operation.ExpectedSHA256 != operation.SHA256 {
					return nil, fmt.Errorf("impossible successful read: %s", operation.ID)
				}
			}
		default:
			return nil, fmt.Errorf("unexpected Mutable operation %q", operation.Type)
		}
		expected[operation.ObjectID] = object
	}
	for objectID, ops := range seeded {
		object, wrote, err := replaySeeded(objectID, ops)
		if err != nil {
			return nil, err
		}
		acknowledged = acknowledged || wrote
		expected[objectID] = object
	}
	if !acknowledged {
		return nil, fmt.Errorf("history contains no acknowledged Mutable writes")
	}
	return expected, nil
}

func SortedExpected(objects map[string]ExpectedObject) []ExpectedObject {
	result := make([]ExpectedObject, 0, len(objects))
	for _, object := range objects {
		result = append(result, object)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ObjectID < result[j].ObjectID })
	return result
}
