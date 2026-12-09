package taskpolicy_test

import (
	"errors"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
)

func TestPolicyValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*taskpolicy.Policy)
	}{
		{
			name: "zero attempts",
			change: func(policy *taskpolicy.Policy) {
				policy.MaxAttempts = 0
			},
		},
		{
			name: "excess attempts",
			change: func(policy *taskpolicy.Policy) {
				policy.MaxAttempts = 11
			},
		},
		{
			name: "zero timeout",
			change: func(policy *taskpolicy.Policy) {
				policy.AttemptTimeout = 0
			},
		},
		{
			name: "excess timeout",
			change: func(policy *taskpolicy.Policy) {
				policy.AttemptTimeout = 2 * time.Hour
			},
		},
		{
			name: "zero retry base",
			change: func(policy *taskpolicy.Policy) {
				policy.RetryBase = 0
			},
		},
		{
			name: "inverted backoff",
			change: func(policy *taskpolicy.Policy) {
				policy.RetryBase = time.Minute
			},
		},
		{
			name: "excess retry cap",
			change: func(policy *taskpolicy.Policy) {
				policy.RetryCap = time.Hour
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			policy := taskpolicy.DefaultPolicy()
			test.change(&policy)

			if err := policy.Validate(taskpolicy.DefaultPolicyLimits()); !errors.Is(err, taskpolicy.ErrInvalidPolicy) {
				t.Fatalf("expected invalid policy, got %v", err)
			}
		})
	}
}

func TestPolicyAcceptsLimitBoundaries(t *testing.T) {
	limits := taskpolicy.DefaultPolicyLimits()
	policy := taskpolicy.Policy{
		MaxAttempts:    limits.MaxAttempts,
		AttemptTimeout: limits.MaxAttemptTimeout,
		RetryBase:      time.Millisecond,
		RetryCap:       limits.MaxRetryCap,
	}

	if err := policy.Validate(limits); err != nil {
		t.Fatal(err)
	}

	limits.MaxAttempts = 0
	if err := policy.Validate(limits); !errors.Is(err, taskpolicy.ErrInvalidPolicy) {
		t.Fatalf("invalid operator limit was accepted: %v", err)
	}
}
