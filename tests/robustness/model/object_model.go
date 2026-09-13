package model

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
)

// Operation is the durable record of one client-visible operation. A failed
// write may have an unknown server-side outcome: the request can reach Raft
// and commit after the client deadline, even though the response is lost.
type Operation struct {
	ID         string `json:"id"`
	Worker     int    `json:"worker"`
	Type       string `json:"type"`
	ObjectID   string `json:"object_id"`
	Offset     uint32 `json:"offset"`
	Size       int    `json:"size"`
	SHA256     string `json:"sha256"`
	StartedAt  int64  `json:"started_at"`
	FinishedAt int64  `json:"finished_at"`
	Status     string `json:"status"`
	Error      string `json:"error,omitempty"`
}

type ExpectedObject struct {
	ObjectID   string
	Size       uint32
	SHA256     string
	Candidates map[string]uint32
}

// ReadHistory reads JSONL so a failed run can be inspected or replayed
// without depending on the test process that produced it.
func ReadHistory(path string) ([]Operation, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return ReadHistoryFrom(file)
}

func ReadHistoryFrom(reader io.Reader) ([]Operation, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	var operations []Operation
	line := 0
	for scanner.Scan() {
		line++
		var operation Operation
		if err := json.Unmarshal(scanner.Bytes(), &operation); err != nil {
			return nil, fmt.Errorf("decode history line %d: %w", line, err)
		}
		operations = append(operations, operation)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read history: %w", err)
	}
	return operations, nil
}

// BuildExpected derives a conservative post-fault model. The last successful
// write is always a candidate and must survive. Writes recorded as errors are
// also candidates only after that successful write, because their response
// may have timed out after the server committed them. A later acknowledged
// write removes older unknown candidates. This models the standard
// distributed-systems "unknown outcome" of a timed-out mutation without
// accepting data that was never present in the client history.
func BuildExpected(operations []Operation) map[string]ExpectedObject {
	ordered := append([]Operation(nil), operations...)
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

func operationOrder(operation Operation) int64 {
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
