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
	TaskTimeout    time.Duration
	RetryBase      time.Duration
	RetryCap       time.Duration
}

// PolicyLimits bounds consumer-selected execution policies.
type PolicyLimits struct {
	MaxSuspensions    int
	MaxAttempts       int
	MaxAttemptTimeout time.Duration
	MaxTaskTimeout    time.Duration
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
		MaxTaskTimeout:    24 * time.Hour,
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

	if limits.MaxTaskTimeout < time.Millisecond || limits.MaxTaskTimeout > 24*time.Hour || limits.MaxTaskTimeout%time.Millisecond != 0 {
		return fmt.Errorf("maximum task timeout must be between 1ms and 24h in whole milliseconds: %w", ErrInvalidPolicy)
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

	if policy.TaskTimeout < 0 || policy.TaskTimeout > limits.MaxTaskTimeout || policy.TaskTimeout%time.Millisecond != 0 {
		return fmt.Errorf("task timeout exceeded policy limits: %w", ErrInvalidPolicy)
	}

	if policy.RetryBase < time.Millisecond || policy.RetryCap < policy.RetryBase {
		return fmt.Errorf("retry base must be positive and no greater than the cap: %w", ErrInvalidPolicy)
	}

	if policy.RetryCap > limits.MaxRetryCap {
		return fmt.Errorf("retry cap exceeded policy limits: %w", ErrInvalidPolicy)
	}

	return nil
}

// Contract preserves the original JSON shape used for immutable definition hashes.
func (policy Policy) Contract() any {
	if policy.TaskTimeout != 0 {
		return policy
	}
	return struct {
		MaxSuspensions int
		MaxAttempts    int
		AttemptTimeout time.Duration
		RetryBase      time.Duration
		RetryCap       time.Duration
	}{
		MaxSuspensions: policy.MaxSuspensions,
		MaxAttempts:    policy.MaxAttempts,
		AttemptTimeout: policy.AttemptTimeout,
		RetryBase:      policy.RetryBase,
		RetryCap:       policy.RetryCap,
	}
}

// TaskTimeoutMilliseconds preserves absence in persistence and HTTP responses.
func (policy Policy) TaskTimeoutMilliseconds() *int64 {
	if policy.TaskTimeout == 0 {
		return nil
	}
	return new(policy.TaskTimeout.Milliseconds())
}

// Overrides records only the fields explicitly supplied by the consumer.
type Overrides struct {
	MaxSuspensions *int
	MaxAttempts    *int
	AttemptTimeout *time.Duration
	TaskTimeout    *time.Duration
	RetryBase      *time.Duration
	RetryCap       *time.Duration
}

// Contract omits an absent timeout from registration hashes and stored overrides.
func (overrides Overrides) Contract() any {
	if overrides.TaskTimeout != nil {
		return overrides
	}
	return struct {
		MaxSuspensions *int
		MaxAttempts    *int
		AttemptTimeout *time.Duration
		RetryBase      *time.Duration
		RetryCap       *time.Duration
	}{
		MaxSuspensions: overrides.MaxSuspensions,
		MaxAttempts:    overrides.MaxAttempts,
		AttemptTimeout: overrides.AttemptTimeout,
		RetryBase:      overrides.RetryBase,
		RetryCap:       overrides.RetryCap,
	}
}

func (overrides Overrides) Resolve(defaults Policy, limits PolicyLimits) (Policy, error) {
	if overrides.TaskTimeout != nil && *overrides.TaskTimeout <= 0 {
		return Policy{}, fmt.Errorf("task timeout must be positive: %w", ErrInvalidPolicy)
	}
	policy := overrides.Apply(defaults)
	return policy, policy.Validate(limits)
}

func (overrides Overrides) Apply(defaults Policy) Policy {
	if overrides.TaskTimeout != nil {
		defaults.TaskTimeout = *overrides.TaskTimeout
	}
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
