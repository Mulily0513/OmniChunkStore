package history

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

// Operation records the client-visible result, not an inferred server commit.
// Data is retained for Immutable Put retries with exactly the same bytes.
type Operation struct {
	ID             string `json:"id"`
	Worker         int    `json:"worker"`
	PoolID         uint64 `json:"pool_id"`
	Type           string `json:"type"`
	ObjectID       string `json:"object_id"`
	Offset         uint32 `json:"offset"`
	Size           int    `json:"size"`
	SHA256         string `json:"sha256"`
	ExpectedSHA256 string `json:"expected_sha256,omitempty"`
	Data           []byte `json:"data,omitempty"`
	PayloadSeed    *int64 `json:"payload_seed,omitempty"`
	StartedAt      int64  `json:"started_at"`
	FinishedAt     int64  `json:"finished_at"`
	Status         string `json:"status"`
	ErrorClass     string `json:"error_class,omitempty"`
	Error          string `json:"error,omitempty"`
	OutcomeBasis   string `json:"outcome_basis,omitempty"`
	ExpectedError  bool   `json:"expected_error,omitempty"`
}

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
	seen := make(map[string]bool)
	line := 0
	for scanner.Scan() {
		line++
		var operation Operation
		if err := json.Unmarshal(scanner.Bytes(), &operation); err != nil {
			return nil, fmt.Errorf("decode history line %d: %w", line, err)
		}
		if err := validateOperation(operation); err != nil {
			return nil, fmt.Errorf("invalid history line %d: %w", line, err)
		}
		if seen[operation.ID] {
			return nil, fmt.Errorf("duplicate operation ID %q on line %d", operation.ID, line)
		}
		seen[operation.ID] = true
		operations = append(operations, operation)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read history: %w", err)
	}
	if len(operations) == 0 {
		return nil, fmt.Errorf("empty operation history")
	}
	return operations, nil
}

func validateOperation(op Operation) error {
	if op.ID == "" || op.PoolID == 0 || op.StartedAt <= 0 || op.FinishedAt < op.StartedAt || op.Worker < 0 {
		return fmt.Errorf("missing or invalid operation metadata")
	}
	if op.Size < 0 || uint64(op.Offset)+uint64(op.Size) > 4*1024*1024 {
		return fmt.Errorf("invalid operation range")
	}
	switch op.Type {
	case "put", "write", "read", "delete", "stat-deleted":
	default:
		return fmt.Errorf("invalid operation type %q", op.Type)
	}
	switch op.Status {
	case Success, Unknown, Rejected, Mismatch:
	default:
		return fmt.Errorf("invalid operation status %q", op.Status)
	}
	if op.ObjectID == "" && (op.Type != "put" || op.Status == Success) {
		return fmt.Errorf("missing object ID")
	}
	if op.Status == Success && op.ErrorClass != "" || op.ExpectedError && op.Status != Rejected {
		return fmt.Errorf("inconsistent error and operation outcome")
	}
	if op.PayloadSeed != nil && (op.Type != "write" || len(op.Data) != 0 || op.Size == 0) {
		return fmt.Errorf("invalid seeded write descriptor")
	}
	if op.Type == "write" || op.Type == "put" || op.Type == "read" && op.Status == Success {
		digest, err := hex.DecodeString(op.SHA256)
		if err != nil || len(digest) != 32 {
			return fmt.Errorf("missing or invalid data digest")
		}
	}
	return nil
}
