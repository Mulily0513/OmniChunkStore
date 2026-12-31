package model

import (
	"bytes"
	"crypto/sha256"
	"fmt"

	"omnistorage/tests/robustness/history"
)

const maxSeededCandidates = 8

func replaySeeded(objectID string, ops []history.Operation) (ExpectedObject, bool, error) {
	object := ExpectedObject{ObjectID: objectID, MayBeAbsent: true, Candidates: make(map[string]uint32)}
	var candidates [][]byte
	var acknowledged bool
	for _, op := range ops {
		switch op.Type {
		case "write":
			if op.PayloadSeed == nil || op.Size <= 0 || uint64(op.Offset)+uint64(op.Size) > 4*1024*1024 {
				return object, false, fmt.Errorf("invalid seeded write: %s", op.ID)
			}
			data := history.SeededPayload(op.Size, *op.PayloadSeed)
			if payloadDigest(data) != op.SHA256 {
				return object, false, fmt.Errorf("seeded write digest mismatch: %s", op.ID)
			}
			if op.Status == history.Rejected {
				continue
			}
			if op.Status != history.Success && op.Status != history.Unknown {
				return object, false, fmt.Errorf("invalid seeded write outcome: %s", op.ID)
			}
			var next [][]byte
			if op.Status == history.Unknown {
				next = append(next, candidates...)
			}
			if object.MayBeAbsent {
				if op.Offset != 0 {
					return object, false, fmt.Errorf("offset write to possibly absent object: %s", op.ID)
				}
				next = appendDistinct(next, data)
			}
			for _, current := range candidates {
				offset := int(op.Offset)
				if offset > len(current) {
					return object, false, fmt.Errorf("gapped write outside the workload contract: %s", op.ID)
				}
				end := offset + len(data)
				if end < len(current) {
					end = len(current)
				}
				if op.Status == history.Success && len(candidates) == 1 && !object.MayBeAbsent && end == len(current) {
					copy(current[offset:], data)
					next = append(next, current)
					continue
				}
				updated := make([]byte, end)
				copy(updated, current)
				copy(updated[offset:], data)
				next = appendDistinct(next, updated)
			}
			if len(next) > maxSeededCandidates {
				return object, false, fmt.Errorf("unresolved write history for %s exceeded %d candidates", objectID, maxSeededCandidates)
			}
			candidates = next
			if op.Status == history.Success {
				acknowledged = true
				object.MayBeAbsent = false
			}
		case "delete":
			switch op.Status {
			case history.Success:
				candidates = nil
				object.MayBeAbsent = true
			case history.Unknown:
				object.MayBeAbsent = true
			case history.Rejected:
			default:
				return object, false, fmt.Errorf("invalid seeded delete outcome: %s", op.ID)
			}
		case "read":
			if op.Status != history.Success {
				continue
			}
			within := false
			end := uint64(op.Offset) + uint64(op.Size)
			for _, data := range candidates {
				if op.Size > 0 && end <= uint64(len(data)) && payloadDigest(data[op.Offset:end]) == op.SHA256 {
					within = true
					break
				}
			}
			if !within || op.ExpectedSHA256 != "" && op.ExpectedSHA256 != op.SHA256 {
				return object, false, fmt.Errorf("impossible seeded read: %s", op.ID)
			}
		default:
			return object, false, fmt.Errorf("invalid seeded operation: %s", op.ID)
		}
	}
	for _, candidate := range candidates {
		object.Candidates[payloadDigest(candidate)] = uint32(len(candidate))
	}
	return object, acknowledged, nil
}

func appendDistinct(candidates [][]byte, data []byte) [][]byte {
	for _, candidate := range candidates {
		if bytes.Equal(candidate, data) {
			return candidates
		}
	}
	return append(candidates, data)
}

func payloadDigest(data []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
