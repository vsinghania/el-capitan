package task_test

import (
	"errors"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
)

func TestPolicyValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*task.Policy)
	}{
		{
			name: "zero attempts",
			change: func(policy *task.Policy) {
				policy.MaxAttempts = 0
			},
		},
		{
			name: "excess attempts",
			change: func(policy *task.Policy) {
				policy.MaxAttempts = 11
			},
		},
		{
			name: "zero timeout",
			change: func(policy *task.Policy) {
				policy.AttemptTimeout = 0
			},
		},
		{
			name: "excess timeout",
			change: func(policy *task.Policy) {
				policy.AttemptTimeout = 2 * time.Hour
			},
		},
		{
			name: "zero retry base",
			change: func(policy *task.Policy) {
				policy.RetryBase = 0
			},
		},
		{
			name: "inverted backoff",
			change: func(policy *task.Policy) {
				policy.RetryBase = time.Minute
			},
		},
		{
			name: "excess retry cap",
			change: func(policy *task.Policy) {
				policy.RetryCap = time.Hour
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			policy := task.DefaultPolicy()
			test.change(&policy)

			if err := policy.Validate(task.DefaultPolicyLimits()); !errors.Is(err, task.ErrInvalidPolicy) {
				t.Fatalf("expected invalid policy, got %v", err)
			}
		})
	}
}

func TestPolicyAcceptsLimitBoundaries(t *testing.T) {
	limits := task.DefaultPolicyLimits()
	policy := task.Policy{
		MaxAttempts:    limits.MaxAttempts,
		AttemptTimeout: limits.MaxAttemptTimeout,
		RetryBase:      time.Millisecond,
		RetryCap:       limits.MaxRetryCap,
	}

	if err := policy.Validate(limits); err != nil {
		t.Fatal(err)
	}

	limits.MaxAttempts = 0
	if err := policy.Validate(limits); !errors.Is(err, task.ErrInvalidPolicy) {
		t.Fatalf("invalid operator limit was accepted: %v", err)
	}
}

func TestDefinitionValidation(t *testing.T) {
	definition := task.Definition{
		Type:         "demo.sum.v1",
		InputSchema:  []byte(`true`),
		OutputSchema: []byte(`true`),
		Policy:       task.DefaultPolicy(),
	}

	if err := definition.Validate(task.DefaultPolicyLimits()); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"", "demo.sum", "demo.sum.v0", "demo sum.v1", "demo.sum.v01"} {
		definition.Type = name
		if err := definition.Validate(task.DefaultPolicyLimits()); !errors.Is(err, task.ErrInvalidDefinition) {
			t.Errorf("invalid type %q accepted: %v", name, err)
		}
	}
}
