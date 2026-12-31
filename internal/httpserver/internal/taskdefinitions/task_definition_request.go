package taskdefinitions

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
)

const (
	maxBodyBytes   = 5*taskdefinition.MaxSchemaBytes + 8*1024
	maxUpdateBytes = 4 * 1024
)

var (
	errBodyTooLarge = errors.New("task definition request exceeded size limit")
	errMediaType    = errors.New("unsupported task definition request media type")
)

type registrationBody struct {
	Name             string                 `json:"name"`
	InputSchema      json.RawMessage        `json:"input_schema"`
	OutputSchema     json.RawMessage        `json:"output_schema"`
	Policy           json.RawMessage        `json:"default_execution_policy"`
	CheckpointSchema json.RawMessage        `json:"checkpoint_schema"`
	Suspension       suspensionSchemaFields `json:"suspension"`
}

type suspensionSchemaFields struct {
	RequestSchema     json.RawMessage `json:"request_schema,omitempty"`
	ResumeInputSchema json.RawMessage `json:"resume_input_schema,omitempty"`
}

type policyRequest struct {
	MaxSuspensions   *int   `json:"max_suspensions,omitempty"`
	MaxAttempts      *int   `json:"max_attempts"`
	AttemptTimeoutMS *int64 `json:"attempt_timeout_ms"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      *int64 `json:"retry_base_ms"`
	RetryCapMS       *int64 `json:"retry_cap_ms"`
}

func (policy policyRequest) overrides() (taskdefinition.PolicyOverrides, error) {
	overrides := taskdefinition.PolicyOverrides{MaxAttempts: policy.MaxAttempts, MaxSuspensions: policy.MaxSuspensions}
	for _, field := range []struct {
		source *int64
		target **time.Duration
	}{
		{policy.AttemptTimeoutMS, &overrides.AttemptTimeout},
		{policy.TaskTimeoutMS, &overrides.TaskTimeout},
		{policy.RetryBaseMS, &overrides.RetryBase},
		{policy.RetryCapMS, &overrides.RetryCap},
	} {
		if field.source == nil {
			continue
		}
		if *field.source < 0 || *field.source > math.MaxInt64/int64(time.Millisecond) {
			return taskdefinition.PolicyOverrides{}, taskpolicy.ErrInvalidPolicy
		}
		duration := time.Duration(*field.source) * time.Millisecond
		*field.target = &duration
	}
	return overrides, nil
}

func decodeRegistration(writer http.ResponseWriter, request *http.Request) (taskdefinition.RegisterRequest, error) {
	if err := requireJSONRequest(request); err != nil {
		return taskdefinition.RegisterRequest{}, err
	}
	keys := request.Header.Values("Idempotency-Key")
	if len(keys) != 1 {
		return taskdefinition.RegisterRequest{}, taskdefinition.ErrInvalidRequest
	}
	raw, fields, err := readObject(writer, request, maxBodyBytes)
	if err != nil {
		return taskdefinition.RegisterRequest{}, err
	}
	displayName, err := takeDisplayName(fields)
	if err != nil {
		return taskdefinition.RegisterRequest{}, err
	}
	if !onlyFields(fields, "name", "input_schema", "output_schema", "default_execution_policy", "checkpoint_schema", "suspension") {
		return taskdefinition.RegisterRequest{}, taskdefinition.ErrInvalidRequest
	}
	if suspension, supplied := fields["suspension"]; supplied {
		schemas, ok := suspension.(map[string]any)
		if !ok || !onlyFields(schemas, "request_schema", "resume_input_schema") {
			return taskdefinition.RegisterRequest{}, taskdefinition.ErrInvalidRequest
		}
	}
	var body registrationBody
	if err := json.Unmarshal(raw, &body); err != nil {
		return taskdefinition.RegisterRequest{}, taskdefinition.ErrInvalidRequest
	}
	policy, err := decodePolicy(fields, body.Policy)
	if err != nil {
		return taskdefinition.RegisterRequest{}, err
	}
	return taskdefinition.RegisterRequest{
		Key:          keys[0],
		Name:         body.Name,
		DisplayName:  displayName,
		InputSchema:  body.InputSchema,
		OutputSchema: body.OutputSchema,
		Policy:       policy,
		InteractionSchemas: taskdefinition.InteractionSchemas{
			CheckpointSchema: body.CheckpointSchema, SuspensionRequestSchema: body.Suspension.RequestSchema,
			ResumeInputSchema: body.Suspension.ResumeInputSchema,
		},
	}, nil
}

func decodeUpdate(writer http.ResponseWriter, request *http.Request) (displayname.Change, error) {
	if err := requireJSONRequest(request); err != nil {
		return displayname.Change{}, err
	}
	_, fields, err := readObject(writer, request, maxUpdateBytes)
	if err != nil {
		return displayname.Change{}, err
	}
	change, err := takeDisplayName(fields)
	if err != nil {
		return displayname.Change{}, err
	}
	if !change.Supplied() || len(fields) != 0 {
		return displayname.Change{}, taskdefinition.ErrInvalidRequest
	}
	return change, nil
}

func requireJSONRequest(request *http.Request) error {
	if request.URL.RawQuery != "" {
		return taskdefinition.ErrInvalidRequest
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return errMediaType
	}
	return nil
}

func readObject(writer http.ResponseWriter, request *http.Request, limit int64) ([]byte, map[string]any, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, limit))
	if err != nil {
		var exceeded *http.MaxBytesError
		if errors.As(err, &exceeded) {
			return nil, nil, errBodyTooLarge
		}
		return nil, nil, taskdefinition.ErrInvalidRequest
	}
	document, err := jsondocument.Decode(raw)
	fields, object := document.(map[string]any)
	if err != nil || !object {
		return nil, nil, taskdefinition.ErrInvalidRequest
	}
	return raw, fields, nil
}

// takeDisplayName removes the only member that can be null, so that the
// remaining members can be checked together.
func takeDisplayName(fields map[string]any) (displayname.Change, error) {
	change, err := displayname.FromMember(fields, "display_name")
	if err != nil {
		return displayname.Change{}, taskdefinition.ErrInvalidRequest
	}
	delete(fields, "display_name")
	return change, nil
}

func decodePolicy(document map[string]any, raw json.RawMessage) (taskdefinition.PolicyOverrides, error) {
	if len(raw) == 0 {
		return taskdefinition.PolicyOverrides{}, nil
	}
	fields, object := document["default_execution_policy"].(map[string]any)
	if !object || !onlyFields(fields, "max_attempts", "max_suspensions", "attempt_timeout_ms", "task_timeout_ms", "retry_base_ms", "retry_cap_ms") {
		return taskdefinition.PolicyOverrides{}, taskpolicy.ErrInvalidPolicy
	}
	var policy policyRequest
	if err := json.Unmarshal(raw, &policy); err != nil {
		return taskdefinition.PolicyOverrides{}, taskpolicy.ErrInvalidPolicy
	}
	return policy.overrides()
}

func onlyFields(fields map[string]any, allowed ...string) bool {
	for key, value := range fields {
		if value == nil || !slices.Contains(allowed, key) {
			return false
		}
	}
	return true
}

func readPageQuery(request *http.Request, cursorField string) (url.Values, int, error) {
	query, err := readQuery(request, "limit", cursorField, "scope")
	if err != nil || !query.Has("limit") {
		return query, 0, err
	}
	limit, err := parsePositiveInteger(query.Get("limit"), strconv.IntSize)
	return query, int(limit), err
}

func readQuery(request *http.Request, allowed ...string) (url.Values, error) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return nil, taskdefinition.ErrInvalidRequest
	}
	for field, values := range query {
		if !slices.Contains(allowed, field) || len(values) != 1 || values[0] == "" {
			return nil, taskdefinition.ErrInvalidRequest
		}
	}
	return query, nil
}

func parsePositiveInteger(value string, bits int) (int64, error) {
	// Signed paths and cursors are invalid even when their numeric value is positive.
	parsed, err := strconv.ParseUint(value, 10, bits-1)
	if err != nil || parsed == 0 {
		return 0, taskdefinition.ErrInvalidRequest
	}
	return int64(parsed), nil
}

func pathValue(request *http.Request, parameter string) (string, error) {
	value := request.PathValue(parameter)
	if request.URL.RawPath == "" {
		return value, nil
	}
	decoded, err := url.PathUnescape(value)
	if err != nil {
		return "", taskdefinition.ErrInvalidRequest
	}
	return decoded, nil
}
