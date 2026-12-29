package main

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
