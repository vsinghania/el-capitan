package workflowdefinitions

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"

	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/workflowspec"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
)

var errMediaType = errors.New("unsupported content type")

func decodeRegistration(writer http.ResponseWriter, request *http.Request) (workflowdefinition.RegisterRequest, error) {
	keys := request.Header.Values("Idempotency-Key")
	if request.URL.RawQuery != "" || len(keys) != 1 {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return workflowdefinition.RegisterRequest{}, errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, workflowdefinition.MaxDefinitionBytes))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrTooLarge
		}
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	document, err := jsondocument.Decode(raw)
	if err != nil {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	fields, ok := workflowspec.Fields(document, "name")
	if !ok {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	name, ok := fields["name"].(string)
	if !ok {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	spec, err := workflowspec.Decode(raw, fields)
	if err != nil {
		return workflowdefinition.RegisterRequest{}, err
	}
	return workflowdefinition.RegisterRequest{Key: keys[0], Name: name, Spec: spec}, nil
}

func parsePage(request *http.Request, cursor string) (url.Values, int, error) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return nil, 0, workflowdefinition.ErrInvalidRequest
	}
	for key, values := range query {
		if (key != cursor && key != "limit") || len(values) != 1 || values[0] == "" {
			return nil, 0, workflowdefinition.ErrInvalidRequest
		}
	}
	if !query.Has("limit") {
		return query, 0, nil
	}
	limit, err := positiveInteger(query.Get("limit"), strconv.IntSize)
	return query, int(limit), err
}

func positiveInteger(value string, bits int) (int64, error) {
	integer, err := strconv.ParseUint(value, 10, bits-1)
	if err != nil || integer == 0 {
		return 0, workflowdefinition.ErrInvalidRequest
	}
	return int64(integer), nil
}

func workflowName(request *http.Request) (string, error) {
	name := request.PathValue("name")
	if request.URL.RawPath == "" {
		return name, nil
	}
	decoded, err := url.PathUnescape(name)
	if err != nil {
		return "", workflowdefinition.ErrInvalidRequest
	}
	return decoded, nil
}
