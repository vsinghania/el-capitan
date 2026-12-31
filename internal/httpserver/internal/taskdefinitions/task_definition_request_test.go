package taskdefinitions

import (
	"cmp"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
)

func TestStrictRegistrationRequest(t *testing.T) {
	const required = `{"name":"repo.parse","input_schema":{"const":9223372036854775807},"output_schema":false`
	tests := []struct {
		name string
		body string
		err  error
	}{
		{"valid", required + `}`, nil},
		{"unknown field", required + `,"version":1}`, taskdefinition.ErrInvalidRequest},
		{"non-object request", `[]`, taskdefinition.ErrInvalidRequest},
		{"trailing document", required + `}{}`, taskdefinition.ErrInvalidRequest},
		{"duplicate name", required + `,"name":"other"}`, taskdefinition.ErrInvalidRequest},
		{"duplicate schema key", `{"name":"one","input_schema":{"type":"object","type":"integer"},"output_schema":true}`, taskdefinition.ErrInvalidRequest},
		{"case variant", required + `,"NAME":"other"}`, taskdefinition.ErrInvalidRequest},
		{"unknown policy field", required + `,"default_execution_policy":{"timeout":1}}`, taskpolicy.ErrInvalidPolicy},
		{"duplicate policy field", required + `,"default_execution_policy":{"max_attempts":1,"max_attempts":2}}`, taskdefinition.ErrInvalidRequest},
		{"null policy field", required + `,"default_execution_policy":{"max_attempts":null}}`, taskpolicy.ErrInvalidPolicy},
		{"null policy", required + `,"default_execution_policy":null}`, taskdefinition.ErrInvalidRequest},
		{"fractional policy", required + `,"default_execution_policy":{"retry_base_ms":1.5}}`, taskpolicy.ErrInvalidPolicy},
		{"duration overflow", required + `,"default_execution_policy":{"attempt_timeout_ms":9223372036854775807}}`, taskpolicy.ErrInvalidPolicy},
		{"display name", required + `,"display_name":" Parse "}`, nil},
		{"null display name", required + `,"display_name":null}`, nil},
		{"blank display name", required + `,"display_name":"  "}`, taskdefinition.ErrInvalidRequest},
		{"display name type", required + `,"display_name":1}`, taskdefinition.ErrInvalidRequest},
		{"duplicate display name", required + `,"display_name":"a","display_name":"b"}`, taskdefinition.ErrInvalidRequest},
		{"display name case variant", required + `,"Display_Name":"a"}`, taskdefinition.ErrInvalidRequest},
		{"null required field", `{"name":"one","input_schema":null,"output_schema":true}`, taskdefinition.ErrInvalidRequest},
		{"too large", strings.Repeat(" ", maxBodyBytes) + `{}`, errBodyTooLarge},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			incoming := httptest.NewRequest(http.MethodPost, definitionsPath, strings.NewReader(test.body))
			incoming.Header.Set("Content-Type", "application/json; charset=utf-8")
			incoming.Header.Set("Idempotency-Key", "consumer-key")
			decoded, err := decodeRegistration(httptest.NewRecorder(), incoming)
			if !errors.Is(err, test.err) {
				t.Fatalf("wanted %v, got %v", test.err, err)
			}
			if test.err == nil && (decoded.Key != "consumer-key" || decoded.Name != "repo.parse" ||
				string(decoded.InputSchema) != `{"const":9223372036854775807}` || string(decoded.OutputSchema) != "false") {
				t.Fatalf("request changed during decoding: %+v", decoded)
			}
		})
	}
}

func TestRegistryQuerySyntax(t *testing.T) {
	for _, query := range []string{
		"limit=0", "limit=-1", "limit=%2B1", "limit=1&limit=2", "limit=1;after_name=foo",
		"after_name", "after_name=%zz", "after_version=2", "unknown=1",
	} {
		t.Run(query, func(t *testing.T) {
			incoming := httptest.NewRequest(http.MethodGet, definitionsPath+"?"+query, nil)
			if _, _, err := readPageQuery(incoming, "after_name"); !errors.Is(err, taskdefinition.ErrInvalidRequest) {
				t.Fatalf("invalid query was accepted: %v", err)
			}
		})
	}
	for _, value := range []string{"0", "-1", "+1", "1.5", "9223372036854775808"} {
		if _, err := parsePositiveInteger(value, 64); !errors.Is(err, taskdefinition.ErrInvalidRequest) {
			t.Errorf("invalid version %q was accepted: %v", value, err)
		}
	}
	if version, err := parsePositiveInteger("9223372036854775807", 64); err != nil || version != 9223372036854775807 {
		t.Fatalf("expected full 64-bit version range: %d, %v", version, err)
	}
}

func TestDefinitionUpdateRequest(t *testing.T) {
	for _, test := range []struct {
		name, target, mediaType, body string
		displayName                   string
		err                           error
	}{
		{name: "set", body: `{"display_name":" Größe 🚀 "}`, displayName: "Größe 🚀"},
		{name: "clear", body: `{"display_name":null}`},
		{name: "empty object", body: `{}`, err: taskdefinition.ErrInvalidRequest},
		{name: "empty body", err: taskdefinition.ErrInvalidRequest},
		{name: "null document", body: `null`, err: taskdefinition.ErrInvalidRequest},
		{name: "empty name", body: `{"display_name":""}`, err: taskdefinition.ErrInvalidRequest},
		{name: "control character", body: `{"display_name":"a\nb"}`, err: taskdefinition.ErrInvalidRequest},
		{name: "wrong type", body: `{"display_name":["a"]}`, err: taskdefinition.ErrInvalidRequest},
		{name: "unknown field", body: `{"display_name":"a","name":"b"}`, err: taskdefinition.ErrInvalidRequest},
		{name: "unknown null field", body: `{"display_name":"a","description":null}`, err: taskdefinition.ErrInvalidRequest},
		{name: "duplicate field", body: `{"display_name":"a","display_name":"b"}`, err: taskdefinition.ErrInvalidRequest},
		{name: "query", target: "?scope=global", body: `{"display_name":"a"}`, err: taskdefinition.ErrInvalidRequest},
		{name: "media type", mediaType: "text/plain", body: `{"display_name":"a"}`, err: errMediaType},
		{name: "too large", body: strings.Repeat(" ", maxUpdateBytes) + `{}`, err: errBodyTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			incoming := httptest.NewRequest(http.MethodPatch, "/v1/definitions/name"+test.target, strings.NewReader(test.body))
			incoming.Header.Set("Content-Type", cmp.Or(test.mediaType, "application/json"))
			change, err := decodeUpdate(httptest.NewRecorder(), incoming)
			if !errors.Is(err, test.err) || change.Supplied() != (test.err == nil) || change.Name() != test.displayName {
				t.Fatalf("got %+v, %v, want %q, %v", change, err, test.displayName, test.err)
			}
		})
	}
}
