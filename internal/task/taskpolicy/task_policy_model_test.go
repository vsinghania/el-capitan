package taskpolicy_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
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

func TestTaskTimeoutBoundsAndLegacyContracts(t *testing.T) {
	defaults := taskpolicy.DefaultPolicy()
	limits := taskpolicy.DefaultPolicyLimits()
	for _, test := range []struct {
		value any
		want  string
	}{
		{defaults.Contract(), `{"MaxSuspensions":10,"MaxAttempts":3,"AttemptTimeout":120000000000,"RetryBase":1000000000,"RetryCap":30000000000}`},
		{taskpolicy.Overrides{}.Contract(), `{"MaxSuspensions":null,"MaxAttempts":null,"AttemptTimeout":null,"RetryBase":null,"RetryCap":null}`},
	} {
		encoded, err := json.Marshal(test.value)
		if err != nil || string(encoded) != test.want {
			t.Fatalf("legacy policy encoding: %s, %v", encoded, err)
		}
	}
	limits.MaxTaskTimeout = 90 * time.Second
	for _, timeout := range []time.Duration{0, -time.Millisecond, time.Microsecond, 90*time.Second + time.Millisecond} {
		overrides := taskpolicy.Overrides{TaskTimeout: &timeout}
		if _, err := overrides.Resolve(defaults, limits); !errors.Is(err, taskpolicy.ErrInvalidPolicy) {
			t.Fatalf("accepted timeout %v: %v", timeout, err)
		}
	}
	for _, timeout := range []time.Duration{time.Millisecond, limits.MaxTaskTimeout} {
		overrides := taskpolicy.Overrides{TaskTimeout: &timeout}
		policy, err := overrides.Resolve(defaults, limits)
		if err != nil || policy.TaskTimeout != timeout || policy.AttemptTimeout != defaults.AttemptTimeout {
			t.Fatalf("resolved timeout %v: %+v, %v", timeout, policy, err)
		}
	}
}
