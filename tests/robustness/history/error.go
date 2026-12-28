package history

import (
	"context"
	"errors"

	omnistore "omnistorage/sdk/go"
)

func ClassifyClientError(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, omnistore.ErrUnknownOutcome), errors.Is(err, omnistore.ErrUnavailable):
		return "unknown-outcome"
	case err == nil:
		return "data-mismatch"
	default:
		return "client-error"
	}
}
