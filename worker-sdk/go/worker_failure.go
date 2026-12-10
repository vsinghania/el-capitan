package workflow

import (
	"errors"

	"github.com/vsinghania/workflow-engine/worker-sdk/go/internal/protocol"
)

type permanentError struct {
	cause error
}

func (err permanentError) Error() string { return err.cause.Error() }

func (err permanentError) Unwrap() error { return err.cause }

// Permanent marks a handler error as terminal. The SDK sends only a stable
// error code to the service. Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{cause: err}
}

type handlerPanic struct{}

func (handlerPanic) Error() string { return "task handler panicked" }

func handlerFailureCode(err error) string {
	var panicError handlerPanic
	var terminalError permanentError
	switch {
	case errors.As(err, &panicError):
		return protocol.HandlerPanicked
	case errors.As(err, &terminalError):
		return protocol.PermanentFailure
	default:
		return protocol.RetryableFailure
	}
}
