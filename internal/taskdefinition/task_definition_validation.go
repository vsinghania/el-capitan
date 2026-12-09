package taskdefinition

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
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
	MaxSchemaBytes  = 64 * 1024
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
	schemas := request.InteractionSchemas
	for _, field := range []struct {
		name   string
		schema *[]byte
	}{
		{"checkpoint", &schemas.CheckpointSchema},
		{"suspension request", &schemas.SuspensionRequestSchema},
		{"resume input", &schemas.ResumeInputSchema},
	} {
		if len(*field.schema) == 0 {
			continue
		}
		*field.schema, err = canonicalSchema(*field.schema)
		if err != nil {
			return Version{}, fmt.Errorf("%s schema: %w", field.name, err)
		}
	}
	return Version{
		InteractionSchemas: schemas,
		VersionSummary:     VersionSummary{Name: request.Name},
		InputSchema:        input,
		OutputSchema:       output,
	}, nil
}

func canonicalSchema(raw []byte) ([]byte, error) {
	if len(raw) > MaxSchemaBytes {
		return nil, ErrSchemaTooLarge
	}
	canonical, err := jsondocument.Canonicalize(raw)
	if err != nil {
		return nil, ErrInvalidSchema
	}
	if len(canonical) > MaxSchemaBytes {
		return nil, ErrSchemaTooLarge
	}
	return canonical, nil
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
