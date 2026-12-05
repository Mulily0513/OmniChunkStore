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
	Data         []byte
	Required     bool
	Deleted      bool
	MayBeDeleted bool
}

// The workload owns each new ID exclusively. Rejected conflict probes never
// become candidate values; an unknown Put can only create its original bytes.
func BuildExpected(operations []history.Operation) (map[string]ExpectedObject, error) {
	ordered := append([]history.Operation(nil), operations...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].StartedAt < ordered[j].StartedAt
	})
	expected := make(map[string]ExpectedObject)
	acknowledged := 0
	for _, op := range ordered {
		if op.Status == "mismatch" {
			return nil, fmt.Errorf("recorded integrity failure: %s", op.ID)
		}
		switch op.Type {
		case "put":
			if op.Status != "success" && op.Status != "unknown" {
				return nil, fmt.Errorf("unexpected Put status %q: %s", op.Status, op.ID)
			}
			sum := sha256.Sum256(op.Data)
			if op.Size < 0 || op.Size > 4*1024*1024 || len(op.Data) != op.Size || hex.EncodeToString(sum[:]) != op.SHA256 {
				return nil, fmt.Errorf("invalid Put payload history: %s", op.ID)
			}
			object, exists := expected[op.ObjectID]
			if exists && (object.SHA256 != op.SHA256 || object.Size != uint32(op.Size)) {
				return nil, fmt.Errorf("different content submitted as normal Put for %s", op.ObjectID)
			}
			if object.Deleted && op.Status == "success" {
				return nil, fmt.Errorf("successful resurrection of %s", op.ObjectID)
			}
			object.ObjectID, object.Size, object.SHA256 = op.ObjectID, uint32(op.Size), op.SHA256
			object.Data = append([]byte(nil), op.Data...)
			if op.Status == "success" {
				object.Required = true
				acknowledged++
			}
			expected[op.ObjectID] = object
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
			object.Required = true
			expected[op.ObjectID] = object
		case "put-conflict":
			if op.Status != "conflict" && op.Status != "unknown" {
				return nil, fmt.Errorf("conflicting Put was not rejected: %s", op.ID)
			}
		case "put-deleted":
			if op.Status != "deleted" && op.Status != "unknown" {
				return nil, fmt.Errorf("deleted ID was reused: %s", op.ID)
			}
		case "stat-deleted":
			if op.Status != "not-found" && op.Status != "unknown" {
				return nil, fmt.Errorf("deleted object remains visible: %s", op.ID)
			}
		default:
			return nil, fmt.Errorf("unexpected Immutable operation type %q", op.Type)
		}
	}
	if acknowledged == 0 {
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
