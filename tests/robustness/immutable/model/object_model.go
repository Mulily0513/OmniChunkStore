package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

	"omnistorage/tests/robustness/history"
)

type ExpectedObject struct {
	ObjectID     string
	Size         uint32
	SHA256       string
	Deleted      bool
	MayBeDeleted bool
}

// Only allocator references returned by successful Put calls are published.
func BuildExpected(operations []history.Operation) (map[string]ExpectedObject, error) {
	ordered := append([]history.Operation(nil), operations...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].StartedAt < ordered[j].StartedAt
	})
	expected := make(map[string]ExpectedObject)
	for _, op := range ordered {
		if op.Status == "mismatch" {
			return nil, fmt.Errorf("recorded integrity failure: %s", op.ID)
		}
		switch op.Type {
		case "put":
			if op.Status != history.Success && op.Status != history.Unknown && op.Status != history.Rejected {
				return nil, fmt.Errorf("unexpected Put status %q: %s", op.Status, op.ID)
			}
			sum := sha256.Sum256(op.Data)
			if op.Size < 0 || op.Size > 4*1024*1024 || len(op.Data) != op.Size || hex.EncodeToString(sum[:]) != op.SHA256 {
				return nil, fmt.Errorf("invalid Put payload history: %s", op.ID)
			}
			if op.Status != history.Success {
				if op.ObjectID != "" {
					return nil, fmt.Errorf("unacknowledged Put published an ID: %s", op.ID)
				}
				continue
			}
			if op.ObjectID == "" {
				return nil, fmt.Errorf("acknowledged Put missing ID: %s", op.ID)
			}
			if _, exists := expected[op.ObjectID]; exists {
				return nil, fmt.Errorf("allocator reused ChunkID %s", op.ObjectID)
			}
			expected[op.ObjectID] = ExpectedObject{ObjectID: op.ObjectID, Size: uint32(op.Size), SHA256: op.SHA256}
		case "delete":
			object, exists := expected[op.ObjectID]
			if !exists {
				return nil, fmt.Errorf("delete has no Put history: %s", op.ObjectID)
			}
			switch op.Status {
			case "success":
				object.Deleted, object.MayBeDeleted = true, false
			case "unknown":
				if !object.Deleted {
					object.MayBeDeleted = true
				}
			case history.Rejected:
			default:
				return nil, fmt.Errorf("unexpected Delete status %q", op.Status)
			}
			expected[op.ObjectID] = object
		case "read":
			if op.Status != "success" {
				continue
			}
			object, exists := expected[op.ObjectID]
			if !exists || object.Deleted || op.Size != int(object.Size) || op.SHA256 != object.SHA256 {
				return nil, fmt.Errorf("invalid successful read: %s", op.ID)
			}
		case "stat-deleted":
			if op.Status != history.Rejected {
				return nil, fmt.Errorf("deleted object remains visible: %s", op.ID)
			}
		default:
			return nil, fmt.Errorf("unexpected Immutable operation type %q", op.Type)
		}
	}
	if len(expected) == 0 {
		return nil, fmt.Errorf("history contains no successful Immutable Puts")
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
