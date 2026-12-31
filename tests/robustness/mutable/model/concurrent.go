package model

import (
	"fmt"

	"omnistorage/tests/robustness/history"
)

func CheckConcurrent(initial []byte, operations []history.Operation, finalDigest string) error {
	if len(operations) != 3 || len(initial) == 0 {
		return fmt.Errorf("concurrent fixture requires two writes and one read against initialized data")
	}
	writes, reads := 0, 0
	for _, op := range operations {
		if op.Status != history.Success || op.StartedAt <= 0 || op.FinishedAt < op.StartedAt ||
			op.Size <= 0 || uint64(op.Offset)+uint64(op.Size) > uint64(len(initial)) {
			return fmt.Errorf("invalid concurrent operation %s", op.ID)
		}
		switch op.Type {
		case "write":
			writes++
			if op.PayloadSeed == nil || payloadDigest(history.SeededPayload(op.Size, *op.PayloadSeed)) != op.SHA256 {
				return fmt.Errorf("invalid concurrent write payload: %s", op.ID)
			}
		case "read":
			reads++
		}
	}
	if reads != 1 || writes != 2 {
		return fmt.Errorf("invalid concurrent operation mix: writes=%d reads=%d", writes, reads)
	}
	for _, order := range [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		data := append([]byte(nil), initial...)
		legal := true
		for index, operationIndex := range order {
			op := operations[operationIndex]
			for _, laterIndex := range order[index+1:] {
				if operations[laterIndex].FinishedAt < op.StartedAt {
					legal = false
					break
				}
			}
			if !legal {
				break
			}
			if op.Type == "write" {
				copy(data[op.Offset:], history.SeededPayload(op.Size, *op.PayloadSeed))
			} else if digest := payloadDigest(data[int(op.Offset) : int(op.Offset)+op.Size]); digest != op.SHA256 {
				legal = false
				break
			}
		}
		if legal && payloadDigest(data) == finalDigest {
			return nil
		}
	}
	return fmt.Errorf("concurrent observation and final data do not match any order respecting real-time precedence")
}
