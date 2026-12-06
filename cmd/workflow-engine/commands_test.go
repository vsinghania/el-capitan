package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/vsinghania/workflow-engine/internal/task"
)

func TestCommandValidationPrecedesConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	for _, arguments := range [][]string{nil, {"unknown"}, {"serve", "extra"}} {
		err := run(t.Context(), arguments)
		if err == nil || !strings.HasPrefix(err.Error(), "usage:") {
			t.Fatalf("invalid command reached configuration loading: %v", err)
		}
	}
}

func TestCatalogCommandErrorsPreserveIdentityAndSanitizeDiagnostics(t *testing.T) {
	private := errors.New("private database diagnostic")
	failure := catalogRegistrationError(private)
	if !errors.Is(failure, private) || strings.Contains(failure.Error(), private.Error()) {
		t.Fatal("catalog command lost error identity or exposed an internal diagnostic")
	}
	validation := catalogRegistrationError(task.ErrInvalidPolicy)
	if !errors.Is(validation, task.ErrInvalidPolicy) || validation.Error() != task.ErrInvalidPolicy.Error() {
		t.Fatal("catalog validation error was not retained")
	}
	cancelled := catalogRegistrationError(context.Canceled)
	if !errors.Is(cancelled, context.Canceled) {
		t.Fatal("command error lost cancellation identity")
	}
}
