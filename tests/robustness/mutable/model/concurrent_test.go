package model

import (
	"testing"

	"omnistorage/tests/robustness/history"
)

func TestCheckConcurrentOrderAndTornRead(t *testing.T) {
	initial := make([]byte, 8)
	firstSeed, secondSeed := int64(9), int64(12)
	first, second := history.SeededPayload(4, firstSeed), history.SeededPayload(4, secondSeed)
	result := append([]byte(nil), initial...)
	copy(result[2:], second)
	copy(result[1:], first)
	operations := []history.Operation{
		{ID: "first", Type: "write", Offset: 1, Size: 4, PayloadSeed: &firstSeed, SHA256: payloadDigest(first), Status: history.Success, StartedAt: 1, FinishedAt: 10},
		{ID: "second", Type: "write", Offset: 2, Size: 4, PayloadSeed: &secondSeed, SHA256: payloadDigest(second), Status: history.Success, StartedAt: 2, FinishedAt: 8},
		{ID: "observe", Type: "read", Size: 8, SHA256: payloadDigest(result), Status: history.Success, StartedAt: 3, FinishedAt: 11},
	}
	if err := CheckConcurrent(initial, operations, payloadDigest(result)); err != nil {
		t.Fatal(err)
	}
	torn := append([]byte(nil), result...)
	torn[3] = second[1]
	operations[2].SHA256 = payloadDigest(torn)
	if err := CheckConcurrent(initial, operations, payloadDigest(result)); err == nil {
		t.Fatal("accepted a torn overlapping write")
	}
	operations[2].SHA256 = payloadDigest(result)
	operations[0].FinishedAt, operations[1].StartedAt = 2, 3
	if err := CheckConcurrent(initial, operations, payloadDigest(result)); err == nil {
		t.Fatal("accepted reverse commit order for non-overlapping calls")
	}
}
