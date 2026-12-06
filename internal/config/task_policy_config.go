package config

import (
	"errors"
	"math"
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
)

// Pointer fields distinguish an omitted default from an explicitly invalid zero.
type policyDocument struct {
	MaxAttempts      *int   `json:"max_attempts"`
	AttemptTimeoutMS *int64 `json:"attempt_timeout_ms"`
	RetryBaseMS      *int64 `json:"retry_base_ms"`
	RetryCapMS       *int64 `json:"retry_cap_ms"`
}

func (document policyDocument) toDomain() (task.Policy, error) {
	policy := task.DefaultPolicy()
	if document.MaxAttempts != nil {
		policy.MaxAttempts = *document.MaxAttempts
	}

	durations := []struct {
		input  *int64
		target *time.Duration
	}{
		{document.AttemptTimeoutMS, &policy.AttemptTimeout},
		{document.RetryBaseMS, &policy.RetryBase},
		{document.RetryCapMS, &policy.RetryCap},
	}

	for _, field := range durations {
		if field.input == nil {
			continue
		}

		if *field.input < 0 || *field.input > math.MaxInt64/int64(time.Millisecond) {
			return task.Policy{}, errors.New("duration in milliseconds is out of range")
		}

		*field.target = time.Duration(*field.input) * time.Millisecond
	}

	return policy, nil
}
