package job

import "errors"

var (
	ErrInvalidRequest         = errors.New("invalid submission")
	ErrPayloadTooLarge        = errors.New("input exceeds payload limit")
	ErrSubmissionConflict     = errors.New("idempotency key already has different content")
	ErrNotFound               = errors.New("job not found")
	ErrTemporarilyUnavailable = errors.New("persistence temporarily unavailable")
)

var ErrBrokerUnavailable = errors.New("broker is unavailable for new submissions")
