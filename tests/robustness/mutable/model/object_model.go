package model

import (
	"sort"

	"omnistorage/tests/robustness/history"
)

type ExpectedObject struct {
	ObjectID   string
	Size       uint32
	SHA256     string
	Candidates map[string]uint32
}

// BuildExpected derives a conservative post-fault model. The last successful
// write is always a candidate and must survive. Writes recorded as errors are
// also candidates only after that successful write, because their response
// may have timed out after the server committed them. A later acknowledged
// write removes older unknown candidates. This models the standard
// distributed-systems "unknown outcome" of a timed-out mutation without
// accepting data that was never present in the client history.
func BuildExpected(operations []history.Operation) map[string]ExpectedObject {
	ordered := append([]history.Operation(nil), operations...)
	sort.SliceStable(ordered, func(i, j int) bool {
		iTime := operationOrder(ordered[i])
		jTime := operationOrder(ordered[j])
		if iTime == jTime {
			return ordered[i].ID < ordered[j].ID
		}
		return iTime < jTime
	})

	expected := make(map[string]ExpectedObject)
	for _, operation := range ordered {
		switch operation.Type {
		case "write":
			size := uint32(operation.Offset) + uint32(operation.Size)
			if operation.Status == "success" {
				expected[operation.ObjectID] = ExpectedObject{
					ObjectID:   operation.ObjectID,
					Size:       size,
					SHA256:     operation.SHA256,
					Candidates: map[string]uint32{operation.SHA256: size},
				}
				continue
			}
			if operation.Status == "error" {
				object, ok := expected[operation.ObjectID]
				if !ok {
					continue
				}
				if object.Candidates == nil {
					object.Candidates = make(map[string]uint32)
				}
				object.Candidates[operation.SHA256] = size
				expected[operation.ObjectID] = object
			}
		case "delete":
			if operation.Status == "success" {
				delete(expected, operation.ObjectID)
			}
		}
	}
	return expected
}

func operationOrder(operation history.Operation) int64 {
	if operation.StartedAt != 0 {
		return operation.StartedAt
	}
	return operation.FinishedAt
}

func SortedExpected(objects map[string]ExpectedObject) []ExpectedObject {
	result := make([]ExpectedObject, 0, len(objects))
	for _, object := range objects {
		result = append(result, object)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ObjectID < result[j].ObjectID })
	return result
}
