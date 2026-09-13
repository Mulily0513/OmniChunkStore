package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"

	"omnistorage/tests/robustness/model"
)

type historyRecorder struct {
	mu   sync.Mutex
	file *os.File
}

func newHistoryRecorder(path string) (*historyRecorder, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("create history %q: %w", path, err)
	}
	return &historyRecorder{file: file}, nil
}

func (r *historyRecorder) append(operation model.Operation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	data, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	if _, err := r.file.Write(append(data, '\n')); err != nil {
		return err
	}
	return r.file.Sync()
}

func (r *historyRecorder) close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.file.Close()
}
