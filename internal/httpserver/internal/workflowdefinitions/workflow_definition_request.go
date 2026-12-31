package workflowdefinitions

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/httpserver/internal/workflowspec"
	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

const maxUpdateBytes = 4 * 1024

var errMediaType = errors.New("unsupported content type")

func decodeRegistration(writer http.ResponseWriter, request *http.Request) (workflowdefinition.RegisterRequest, error) {
	keys := request.Header.Values("Idempotency-Key")
	if request.URL.RawQuery != "" || len(keys) != 1 {
		return workflowdefinition.RegisterRequest{}, workflowdefinition.ErrInvalidRequest
	}
	raw, members, err := readObject(writer, request, workflowdefinition.MaxDefinitionBytes)
	if err != nil {
		return workflowdefinition.RegisterRequest{}, err
	}
	displayName, err := takeDisplayName(members)
	if err != nil {
		return workflowdefinition.RegisterRequest{}, err
	}
	fields, ok := workflowspec.Fields(members, "name")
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
	return workflowdefinition.RegisterRequest{Key: keys[0], Name: name, DisplayName: displayName, Spec: spec}, nil
}

func decodeUpdate(writer http.ResponseWriter, request *http.Request) (displayname.Change, error) {
	if request.URL.RawQuery != "" {
		return displayname.Change{}, workflowdefinition.ErrInvalidRequest
	}
	_, members, err := readObject(writer, request, maxUpdateBytes)
	if err != nil {
		return displayname.Change{}, err
	}
	change, err := takeDisplayName(members)
	if err != nil {
		return displayname.Change{}, err
	}
	if !change.Supplied() || len(members) != 0 {
		return displayname.Change{}, workflowdefinition.ErrInvalidRequest
	}
	return change, nil
}

func readObject(writer http.ResponseWriter, request *http.Request, limit int64) ([]byte, map[string]any, error) {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return nil, nil, errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, limit))
	if err != nil {
		var exceeded *http.MaxBytesError
		if errors.As(err, &exceeded) {
			return nil, nil, workflowdefinition.ErrTooLarge
		}
		return nil, nil, workflowdefinition.ErrInvalidRequest
	}
	document, err := jsondocument.Decode(raw)
	members, object := document.(map[string]any)
	if err != nil || !object {
		return nil, nil, workflowdefinition.ErrInvalidRequest
	}
	return raw, members, nil
}

// takeDisplayName removes the member, which the shared workflow declaration
// does not know.
func takeDisplayName(members map[string]any) (displayname.Change, error) {
	change, err := displayname.FromMember(members, "display_name")
	if err != nil {
		return displayname.Change{}, workflowdefinition.ErrInvalidRequest
	}
	delete(members, "display_name")
	return change, nil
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
