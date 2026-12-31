package history

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

type Recorder struct {
	mu   sync.Mutex
	file *os.File
}

func NewRecorder(path string) (*Recorder, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("create history %q: %w", path, err)
	}
	return &Recorder{file: file}, nil
}

func NewAppender(path string) (*Recorder, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("append history %q: %w", path, err)
	}
	return &Recorder{file: file}, nil
}

func (r *Recorder) Append(operation Operation) error {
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

func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.file.Close()
}
