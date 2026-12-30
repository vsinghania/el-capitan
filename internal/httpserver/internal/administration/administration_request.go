package administration

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/jsondocument"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const maxBodyBytes = 4 * 1024

var (
	errMediaType = errors.New("unsupported media type")
	errBodySize  = errors.New("request body exceeded limit")
)

type createTenantRequest struct {
	Name              string  `json:"name"`
	InitialAPIKeyName *string `json:"initial_api_key_name"`

	InitialAPIKeyCanReadBrokerCredentials bool `json:"initial_api_key_can_read_broker_credentials"`
}

// initialKeyName is empty when the request omits the name. An explicit empty
// name is invalid.
func (request createTenantRequest) initialKeyName() (string, error) {
	if request.InitialAPIKeyName == nil {
		return "", nil
	}
	if *request.InitialAPIKeyName == "" {
		return "", provisioning.ErrInvalid
	}
	return *request.InitialAPIKeyName, nil
}

type changeTenantRequest struct {
	Status string `json:"status"`
}

type createKeyRequest struct {
	Name      string     `json:"name"`
	ExpiresAt *time.Time `json:"expires_at"`

	CanReadBrokerCredentials bool `json:"can_read_broker_credentials"`
}

func decodeBody(writer http.ResponseWriter, request *http.Request, target any, allowed ...string) error {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return errMediaType
	}
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maxBodyBytes))
	if err != nil {
		var size *http.MaxBytesError
		if errors.As(err, &size) {
			return errBodySize
		}
		return tenant.ErrInvalid
	}
	document, err := jsondocument.Decode(raw)
	fields, object := document.(map[string]any)
	if err != nil || !object {
		return tenant.ErrInvalid
	}
	for field := range fields {
		if !slices.Contains(allowed, field) {
			return tenant.ErrInvalid
		}
	}
	if err := json.Unmarshal(raw, target); err != nil {
		return tenant.ErrInvalid
	}
	return nil
}

func idempotencyKey(request *http.Request) (string, error) {
	values := request.Header.Values("Idempotency-Key")
	if len(values) != 1 {
		return "", provisioning.ErrInvalid
	}
	return values[0], nil
}

func pageQuery(request *http.Request) (string, int, error) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return "", 0, tenant.ErrInvalid
	}
	for name, values := range query {
		if (name != "after" && name != "limit") || len(values) != 1 || values[0] == "" {
			return "", 0, tenant.ErrInvalid
		}
	}
	if !query.Has("limit") {
		return query.Get("after"), 0, nil
	}
	limit, err := strconv.ParseUint(query.Get("limit"), 10, 7)
	if err != nil || limit < 1 || limit > 100 {
		return "", 0, tenant.ErrInvalid
	}
	return query.Get("after"), int(limit), nil
}
