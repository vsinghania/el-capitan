package workflowruns

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	httpjson "encoding/json/v2"
	"github.com/vsinghania/el-capitan/internal/httpserver/internal/workflowspec"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const maxSubmissionBytes = workflowdefinition.MaxDefinitionBytes + workflowrun.MaxInputBytes + 256<<10

var errMediaType = errors.New("unsupported workflow run request media type")

type submitBody struct {
	Definition       json.RawMessage `json:"definition"`
	InlineDefinition json.RawMessage `json:"inline_definition"`
	Input            json.RawMessage `json:"input"`
}

type definitionReference struct {
	Name    string `json:"name"`
	Version int64  `json:"version"`
}

func decodeSubmission(writer http.ResponseWriter, request *http.Request) (workflowrun.SubmitRequest, error) {
	keys, correlationIDs := request.Header.Values("Idempotency-Key"), request.Header.Values("X-Correlation-ID")
	if request.URL.RawQuery != "" || len(keys) != 1 || len(correlationIDs) > 1 {
		return workflowrun.SubmitRequest{}, workflowrun.ErrInvalidRequest
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return workflowrun.SubmitRequest{}, errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maxSubmissionBytes))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return workflowrun.SubmitRequest{}, workflowrun.ErrTooLarge
		}
		return workflowrun.SubmitRequest{}, workflowrun.ErrInvalidRequest
	}

	var body submitBody
	if err := httpjson.Unmarshal(raw, &body, httpjson.RejectUnknownMembers(true)); err != nil ||
		(len(body.Definition) == 0) == (len(body.InlineDefinition) == 0) || len(body.Input) == 0 {
		return workflowrun.SubmitRequest{}, workflowrun.ErrInvalidRequest
	}
	if _, err := jsondocument.Decode(body.Input); err != nil {
		return workflowrun.SubmitRequest{}, workflowrun.ErrInvalidRequest
	}
	input := workflowrun.SubmitRequest{Key: keys[0], CorrelationID: request.Header.Get("X-Correlation-ID"), Input: body.Input}
	if len(body.Definition) != 0 {
		var reference definitionReference
		if err := httpjson.Unmarshal(body.Definition, &reference, httpjson.RejectUnknownMembers(true)); err != nil ||
			reference.Name == "" || reference.Version < 1 {
			return workflowrun.SubmitRequest{}, workflowrun.ErrInvalidRequest
		}
		input.Definition = (*workflowrun.DefinitionReference)(&reference)
		return input, nil
	}

	// Decode the declaration at its own boundary so the wrapper does not
	// consume any of the registry's JSON nesting budget.
	document, err := jsondocument.Decode(body.InlineDefinition)
	inline, ok := workflowspec.Fields(document)
	if err != nil || !ok {
		return workflowrun.SubmitRequest{}, workflowrun.ErrInvalidRequest
	}
	spec, err := workflowspec.Decode(body.InlineDefinition, inline)
	if err != nil {
		return workflowrun.SubmitRequest{}, err
	}
	input.InlineDefinition = &spec
	return input, nil
}

func parsePage(request *http.Request, parameters ...string) (url.Values, int, error) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return nil, 0, workflowrun.ErrInvalidRequest
	}
	for key, values := range query {
		if (key != "limit" && !slices.Contains(parameters, key)) || len(values) != 1 || values[0] == "" {
			return nil, 0, workflowrun.ErrInvalidRequest
		}
	}
	if !query.Has("limit") {
		return query, 0, nil
	}
	limit, err := strconv.ParseUint(query.Get("limit"), 10, strconv.IntSize-1)
	if err != nil || limit == 0 {
		return nil, 0, workflowrun.ErrInvalidRequest
	}
	return query, int(limit), nil
}
