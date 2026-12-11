package immutable

import (
	"context"
	"errors"
	"testing"
)

func TestChaserOwnsPayloadAndDrainsOnClose(t *testing.T) {
	var chaser Chaser
	payload := []byte("owned")
	type result struct {
		payload string
		err     error
	}
	finished := make(chan result, 1)
	if !chaser.tryStart(payload, func(ctx context.Context, owned []byte) {
		<-ctx.Done()
		finished <- result{string(owned), ctx.Err()}
	}) {
		t.Fatal("first chase was not admitted")
	}
	defer chaser.Close()
	payload[0] = 'X'
	if chaser.tryStart(payload, func(context.Context, []byte) {}) {
		t.Fatal("second chase was admitted while the first was active")
	}
	chaser.Close()
	select {
	case got := <-finished:
		if got.payload != "owned" || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("worker observed payload %q and error %v", got.payload, got.err)
		}
	default:
		t.Fatal("Close returned before the worker completed")
	}
	if chaser.tryStart(payload, func(context.Context, []byte) {}) {
		t.Fatal("closed chaser admitted work")
	}
}
