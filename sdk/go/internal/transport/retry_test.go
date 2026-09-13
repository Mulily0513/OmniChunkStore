package transport

import (
	"context"
	"errors"
	"testing"

	"omnistorage/sdk/go/internal/status"
)

func TestDoRetriesLeaderChange(t *testing.T) {
	attempts := 0
	err := Do(context.Background(), 3, func(context.Context) error {
		attempts++
		if attempts < 3 {
			return &status.StatusError{Status: status.StatusNotLeader}
		}
		return nil
	})
	if err != nil || attempts != 3 {
		t.Fatalf("Do() = err %v after %d attempts, want success after 3", err, attempts)
	}
}

func TestDoDoesNotRetryInvalidRequest(t *testing.T) {
	attempts := 0
	want := &status.StatusError{Status: status.StatusInvalidRequest}
	err := Do(context.Background(), 3, func(context.Context) error {
		attempts++
		return want
	})
	if !errors.Is(err, want) || attempts != 1 {
		t.Fatalf("Do() = err %v after %d attempts, want one invalid request attempt", err, attempts)
	}
}

func TestShouldRetryOnlyTransientStatuses(t *testing.T) {
	if !ShouldRetry(&status.StatusError{Status: status.StatusRetryLater}) {
		t.Fatal("RetryLater was not classified as retryable")
	}
	if ShouldRetry(&status.StatusError{Status: status.StatusNotFound}) {
		t.Fatal("NotFound was classified as retryable")
	}
}
