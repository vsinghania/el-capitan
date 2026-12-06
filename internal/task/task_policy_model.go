package task

import (
	"errors"
	"fmt"
	"time"
)

var ErrInvalidPolicy = errors.New("invalid execution policy")

// Policy is the effective policy for a task type. Accepted jobs will retain a
// snapshot so later configuration changes cannot change their retry budget.
type Policy struct {
	MaxAttempts    int
	AttemptTimeout time.Duration
	RetryBase      time.Duration
	RetryCap       time.Duration
}

// PolicyLimits bounds consumer-selected execution policies.
type PolicyLimits struct {
	MaxAttempts       int
	MaxAttemptTimeout time.Duration
	MaxRetryCap       time.Duration
}

func DefaultPolicy() Policy {
	return Policy{
		MaxAttempts:    3,
		AttemptTimeout: 2 * time.Minute,
		RetryBase:      time.Second,
		RetryCap:       30 * time.Second,
	}
}

func DefaultPolicyLimits() PolicyLimits {
	return PolicyLimits{
		MaxAttempts:       10,
		MaxAttemptTimeout: time.Hour,
		MaxRetryCap:       5 * time.Minute,
	}
}

func (limits PolicyLimits) Validate() error {
	if limits.MaxAttempts < 1 {
		return fmt.Errorf("maximum attempts must be positive: %w", ErrInvalidPolicy)
	}

	if limits.MaxAttemptTimeout < time.Millisecond || limits.MaxRetryCap < time.Millisecond {
		return fmt.Errorf("duration limits must be at least one millisecond: %w", ErrInvalidPolicy)
	}

	return nil
}

func (policy Policy) Validate(limits PolicyLimits) error {
	if err := limits.Validate(); err != nil {
		return err
	}

	if policy.MaxAttempts < 1 || policy.MaxAttempts > limits.MaxAttempts {
		return fmt.Errorf("attempt count exceeded policy limits: %w", ErrInvalidPolicy)
	}

	if policy.AttemptTimeout < time.Millisecond || policy.AttemptTimeout > limits.MaxAttemptTimeout {
		return fmt.Errorf("attempt timeout exceeded policy limits: %w", ErrInvalidPolicy)
	}

	if policy.RetryBase < time.Millisecond || policy.RetryCap < policy.RetryBase {
		return fmt.Errorf("retry base must be positive and no greater than the cap: %w", ErrInvalidPolicy)
	}

	if policy.RetryCap > limits.MaxRetryCap {
		return fmt.Errorf("retry cap exceeded policy limits: %w", ErrInvalidPolicy)
	}

	return nil
}
