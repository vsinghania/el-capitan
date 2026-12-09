package taskpolicy

import (
	"errors"
	"fmt"
	"time"
)

var ErrInvalidPolicy = errors.New("invalid execution policy")

// Policy is the effective policy for a task. Accepted tasks retain a
// snapshot so later configuration changes cannot change their retry budget.
type Policy struct {
	MaxSuspensions int
	MaxAttempts    int
	AttemptTimeout time.Duration
	RetryBase      time.Duration
	RetryCap       time.Duration
}

// PolicyLimits bounds consumer-selected execution policies.
type PolicyLimits struct {
	MaxSuspensions    int
	MaxAttempts       int
	MaxAttemptTimeout time.Duration
	MaxRetryCap       time.Duration
}

func DefaultPolicy() Policy {
	return Policy{
		MaxAttempts:    3,
		MaxSuspensions: 10,
		AttemptTimeout: 2 * time.Minute,
		RetryBase:      time.Second,
		RetryCap:       30 * time.Second,
	}
}

func DefaultPolicyLimits() PolicyLimits {
	return PolicyLimits{
		MaxAttempts:       10,
		MaxSuspensions:    100,
		MaxAttemptTimeout: time.Hour,
		MaxRetryCap:       5 * time.Minute,
	}
}

func (limits PolicyLimits) Validate() error {
	if limits.MaxSuspensions < 0 || limits.MaxSuspensions > 100 {
		return fmt.Errorf("maximum suspensions must be between 0 and 100: %w", ErrInvalidPolicy)
	}
	if limits.MaxAttempts < 1 || limits.MaxAttempts > 100 {
		return fmt.Errorf("maximum attempts must be between 1 and 100: %w", ErrInvalidPolicy)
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

	if policy.MaxSuspensions < 0 || policy.MaxSuspensions > limits.MaxSuspensions {
		return fmt.Errorf("suspension budget exceeded policy limits: %w", ErrInvalidPolicy)
	}
	if policy.MaxAttempts < 1 || policy.MaxAttempts > limits.MaxAttempts {
		return fmt.Errorf("attempt count exceeded policy limits: %w", ErrInvalidPolicy)
	}

	if policy.AttemptTimeout%time.Millisecond != 0 || policy.RetryBase%time.Millisecond != 0 || policy.RetryCap%time.Millisecond != 0 {
		return fmt.Errorf("policy durations must use whole milliseconds: %w", ErrInvalidPolicy)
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

// Overrides records only the fields explicitly supplied by the consumer.
type Overrides struct {
	MaxSuspensions *int
	MaxAttempts    *int
	AttemptTimeout *time.Duration
	RetryBase      *time.Duration
	RetryCap       *time.Duration
}

func (overrides Overrides) Apply(defaults Policy) Policy {
	if overrides.MaxSuspensions != nil {
		defaults.MaxSuspensions = *overrides.MaxSuspensions
	}
	if overrides.MaxAttempts != nil {
		defaults.MaxAttempts = *overrides.MaxAttempts
	}
	if overrides.AttemptTimeout != nil {
		defaults.AttemptTimeout = *overrides.AttemptTimeout
	}
	if overrides.RetryBase != nil {
		defaults.RetryBase = *overrides.RetryBase
	}
	if overrides.RetryCap != nil {
		defaults.RetryCap = *overrides.RetryCap
	}
	return defaults
}
