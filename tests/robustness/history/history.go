package history

import (
	"bufio"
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
	StartedAt      int64  `json:"started_at"`
	FinishedAt     int64  `json:"finished_at"`
	Status         string `json:"status"`
	ErrorClass     string `json:"error_class,omitempty"`
	Error          string `json:"error,omitempty"`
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
