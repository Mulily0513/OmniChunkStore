package history

import (
	"context"
	"errors"
	"fmt"

	omnistore "omnistorage/sdk/go"
)

const (
	Success  = "success"
	Unknown  = "unknown"
	Rejected = "rejected"
	Mismatch = "mismatch"
)

func RecordCount(op *Operation, count, want int, err error, mutation bool) {
	if err == nil && count == want {
		return
	}
	op.Error = fmt.Sprintf("%s: n=%d want=%d err=%v", op.Type, count, want, err)
	if err == nil || count != 0 {
		op.Status, op.ErrorClass = Mismatch, "data-mismatch"
		return
	}
	RecordError(op, err, mutation)
}

func RecordError(op *Operation, err error, mutation bool) {
	op.ErrorClass = ClassifyClientError(err)
	if op.Error == "" {
		op.Error = err.Error()
	}
	op.Status, op.OutcomeBasis = Rejected, "no successful response to read-only request"
	if !mutation {
		return
	}
	switch {
	case errors.Is(err, omnistore.ErrUnknownOutcome):
		op.Status, op.OutcomeBasis = Unknown, "SDK explicitly reports an uncertain mutation"
	case errors.Is(err, omnistore.ErrInvalidArgument), errors.Is(err, omnistore.ErrOutOfRange),
		errors.Is(err, omnistore.ErrUnsupported), errors.Is(err, omnistore.ErrNotLeader):
		op.OutcomeBasis = "validation or routing rejection without SDK unknown-outcome marker"
	default:
		op.Status, op.OutcomeBasis = Unknown, "public error does not prove no mutation; RDMA cancellation and mapped unavailable may hide send state"
	}
}

func ClassifyClientError(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, omnistore.ErrUnknownOutcome):
		return "unknown-outcome"
	case errors.Is(err, omnistore.ErrUnavailable):
		return "unavailable"
	case errors.Is(err, omnistore.ErrNotLeader):
		return "not-leader"
	case errors.Is(err, omnistore.ErrInvalidArgument), errors.Is(err, omnistore.ErrOutOfRange):
		return "invalid-argument"
	case err == nil:
		return "data-mismatch"
	default:
		return "client-error"
	}
}
