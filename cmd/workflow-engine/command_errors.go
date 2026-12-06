package main

import (
	"errors"

	"github.com/vsinghania/workflow-engine/internal/task"
)

// commandError preserves the underlying error for classification while keeping
// driver diagnostics and connection strings out of CLI logs.
type commandError struct {
	message string
	cause   error
}

func (failure *commandError) Error() string {
	return failure.message
}

func (failure *commandError) Unwrap() error {
	return failure.cause
}

func catalogRegistrationError(err error) error {
	message := "task catalog registration failed"
	if errors.Is(err, task.ErrInvalidPolicy) ||
		errors.Is(err, task.ErrInvalidDefinition) ||
		errors.Is(err, task.ErrDefinitionConflict) ||
		errors.Is(err, task.ErrInvalidCatalog) ||
		errors.Is(err, task.ErrInvalidSchema) {
		message = err.Error()
	}
	return &commandError{message: message, cause: err}
}
