package tasks

import (
	"errors"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"encoding/json/jsontext"
	json "encoding/json/v2"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
)

var errMediaType = errors.New("unsupported task request media type")

type submitBody struct {
	Definition definitionReference `json:"definition"`
	Input      jsontext.Value      `json:"input"`
	Policy     jsontext.Value      `json:"execution_policy"`
}

type definitionReference struct {
	Scope   taskdefinition.Scope `json:"scope,omitempty"`
	Name    string               `json:"name"`
	Version int64                `json:"version"`
}

func decodeSubmission(writer http.ResponseWriter, request *http.Request) (task.SubmitRequest, error) {
	keys, correlationIDs := request.Header.Values("Idempotency-Key"), request.Header.Values("X-Correlation-ID")
	if request.URL.RawQuery != "" || len(keys) != 1 || len(correlationIDs) > 1 {
		return task.SubmitRequest{}, task.ErrInvalidRequest
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return task.SubmitRequest{}, errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, task.MaxInputBytes+4*1024))
	var limitErr *http.MaxBytesError
	if errors.As(err, &limitErr) {
		return task.SubmitRequest{}, task.ErrPayloadTooLarge
	}
	var body submitBody
	document, decodeErr := jsondocument.Decode(raw)
	fields, object := document.(map[string]any)
	if err != nil || decodeErr != nil || !object || json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)) != nil {
		return task.SubmitRequest{}, task.ErrInvalidRequest
	}
	definition, object := fields["definition"].(map[string]any)
	if scope, supplied := definition["scope"]; !object || supplied && scope == nil {
		return task.SubmitRequest{}, task.ErrInvalidRequest
	}
	policy, err := decodePolicy(body.Policy)
	if err != nil {
		return task.SubmitRequest{}, err
	}
	return task.SubmitRequest{
		Key: keys[0], CorrelationID: request.Header.Get("X-Correlation-ID"), Input: body.Input, Policy: policy,
		Definition: taskdefinition.VersionReference{Scope: body.Definition.Scope, Name: body.Definition.Name, Version: body.Definition.Version},
	}, nil
}

func decodePolicy(raw jsontext.Value) (taskpolicy.Overrides, error) {
	if len(raw) == 0 {
		return taskpolicy.Overrides{}, nil
	}
	var fields map[string]jsontext.Value
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return taskpolicy.Overrides{}, taskpolicy.ErrInvalidPolicy
	}
	var policy taskpolicy.Overrides
	for name, field := range fields {
		value, err := strconv.ParseInt(string(field), 10, 64)
		if err != nil {
			return taskpolicy.Overrides{}, taskpolicy.ErrInvalidPolicy
		}
		if name == "max_attempts" || name == "max_suspensions" {
			if value < math.MinInt || value > math.MaxInt {
				return taskpolicy.Overrides{}, taskpolicy.ErrInvalidPolicy
			}
			if name == "max_suspensions" {
				policy.MaxSuspensions = new(int(value))
			} else {
				policy.MaxAttempts = new(int(value))
			}
			continue
		}
		if value < math.MinInt64/int64(time.Millisecond) || value > math.MaxInt64/int64(time.Millisecond) {
			return taskpolicy.Overrides{}, taskpolicy.ErrInvalidPolicy
		}
		duration := new(time.Duration(value) * time.Millisecond)
		switch name {
		case "task_timeout_ms":
			policy.TaskTimeout = duration
		case "attempt_timeout_ms":
			policy.AttemptTimeout = duration
		case "retry_base_ms":
			policy.RetryBase = duration
		case "retry_cap_ms":
			policy.RetryCap = duration
		default:
			return taskpolicy.Overrides{}, taskpolicy.ErrInvalidPolicy
		}
	}
	return policy, nil
}

func readPageQuery(request *http.Request, allowed ...string) (url.Values, int, error) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return nil, 0, task.ErrInvalidRequest
	}
	for key, values := range query {
		if (key != "limit" && !slices.Contains(allowed, key)) || len(values) != 1 || values[0] == "" {
			return nil, 0, task.ErrInvalidRequest
		}
	}
	limit, err := positiveField(query, "limit")
	return query, limit, err
}

func positiveField(query url.Values, field string) (int, error) {
	if !query.Has(field) {
		return 0, nil
	}
	value, err := strconv.ParseUint(query.Get(field), 10, strconv.IntSize-1)
	if err != nil || value == 0 {
		return 0, task.ErrInvalidRequest
	}
	return int(value), nil
}

type resumeBody struct {
	Input jsontext.Value `json:"input"`
}

type terminationBody struct {
	Reason string `json:"reason"`
}

func decodeSuspensionTransition(writer http.ResponseWriter, request *http.Request, body any, limit int64) (string, error) {
	keys := request.Header.Values("Idempotency-Key")
	if request.URL.RawQuery != "" || len(keys) != 1 {
		return "", task.ErrInvalidRequest
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return "", errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, limit))
	var limitErr *http.MaxBytesError
	if errors.As(err, &limitErr) {
		return "", task.ErrPayloadTooLarge
	}
	if err != nil {
		return "", task.ErrInvalidRequest
	}
	document, err := jsondocument.Decode(raw)
	_, object := document.(map[string]any)
	if err != nil || !object || json.Unmarshal(raw, body, json.RejectUnknownMembers(true)) != nil {
		return "", task.ErrInvalidRequest
	}
	return keys[0], nil
}
