package taskdefinition

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/task"
)

var (
	ErrInvalidRequest       = errors.New("invalid task definition request")
	ErrInvalidSchema        = errors.New("invalid task definition schema")
	ErrSchemaTooLarge       = errors.New("task definition schema exceeded size limit")
	ErrRegistrationConflict = errors.New("task definition registration key already has different content")
	ErrUnexpectedVersion    = errors.New("global version is occupied or cannot be allocated")
	ErrNotFound             = errors.New("task definition or version not found")
	ErrUnavailable          = errors.New("task definition storage is unavailable")

	namePattern     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)
	versionedSuffix = regexp.MustCompile(`\.[vV][0-9]+$`)
)

const (
	defaultPageSize = 25
	maxPageSize     = 100
)

func validName(name string) bool {
	return len(name) <= 128 && namePattern.MatchString(name) && !versionedSuffix.MatchString(name)
}

func registrationVersion(request RegisterRequest) (Version, error) {
	if !validName(request.Name) || !identity.ValidIdempotencyKey(request.Key) {
		return Version{}, ErrInvalidRequest
	}
	input, err := canonicalSchema(request.InputSchema)
	if err != nil {
		return Version{}, fmt.Errorf("input schema: %w", err)
	}
	output, err := canonicalSchema(request.OutputSchema)
	if err != nil {
		return Version{}, fmt.Errorf("output schema: %w", err)
	}
	return Version{
		VersionSummary: VersionSummary{Name: request.Name},
		InputSchema:    input,
		OutputSchema:   output,
	}, nil
}

func canonicalSchema(raw []byte) ([]byte, error) {
	if len(raw) > task.MaxSchemaBytes {
		return nil, ErrSchemaTooLarge
	}
	canonical, err := jsondocument.Canonicalize(raw)
	if err != nil {
		return nil, ErrInvalidSchema
	}
	if len(canonical) > task.MaxSchemaBytes {
		return nil, ErrSchemaTooLarge
	}
	return canonical, nil
}

func validatePolicy(policy task.Policy, limits task.PolicyLimits) error {
	if policy.AttemptTimeout%time.Millisecond != 0 || policy.RetryBase%time.Millisecond != 0 ||
		policy.RetryCap%time.Millisecond != 0 {
		return fmt.Errorf("policy durations must use whole milliseconds: %w", task.ErrInvalidPolicy)
	}
	return policy.Validate(limits)
}

func resolvePolicy(defaults task.Policy, overrides PolicyOverrides) task.Policy {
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

func pageSize(limit int) (int, error) {
	if limit < 0 || limit > maxPageSize {
		return 0, ErrInvalidRequest
	}
	if limit == 0 {
		return defaultPageSize, nil
	}
	return limit, nil
}
