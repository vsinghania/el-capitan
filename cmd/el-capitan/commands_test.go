package main

import (
	"errors"
	"strings"
	"testing"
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

func TestCommandErrorPreservesIdentityAndSanitizesDiagnostics(t *testing.T) {
	private := errors.New("private database diagnostic")
	failure := &commandError{message: "storage unavailable", cause: private}
	if !errors.Is(failure, private) || strings.Contains(failure.Error(), private.Error()) {
		t.Fatal("command lost error identity or exposed an internal diagnostic")
	}
}
