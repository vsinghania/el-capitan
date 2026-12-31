package workflowdefinitions

import (
	"cmp"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

func TestRegistrationReadsOptionalDisplayName(t *testing.T) {
	const required = `{"name":"repo.flow","nodes":[],"output":null`
	for _, test := range []struct {
		body     string
		supplied bool
		name     string
		err      error
	}{
		{body: required + `}`},
		{body: required + `,"display_name":null}`, supplied: true},
		{body: required + `,"display_name":" Flow "}`, supplied: true, name: "Flow"},
		{body: required + `,"display_name":" "}`, err: workflowdefinition.ErrInvalidRequest},
		{body: required + `,"display_name":false}`, err: workflowdefinition.ErrInvalidRequest},
		{body: required + `,"Display_Name":"Flow"}`, err: workflowdefinition.ErrInvalidRequest},
	} {
		incoming := httptest.NewRequest(http.MethodPost, "/v1/workflow-definitions", strings.NewReader(test.body))
		incoming.Header.Set("Content-Type", "application/json")
		incoming.Header.Set("Idempotency-Key", "consumer-key")
		decoded, err := decodeRegistration(httptest.NewRecorder(), incoming)
		if !errors.Is(err, test.err) || decoded.DisplayName.Supplied() != test.supplied || decoded.DisplayName.Name() != test.name {
			t.Errorf("%s: %+v, %v", test.body, decoded.DisplayName, err)
		}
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
		{name: "empty object", body: `{}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "empty body", err: workflowdefinition.ErrInvalidRequest},
		{name: "null document", body: `null`, err: workflowdefinition.ErrInvalidRequest},
		{name: "empty name", body: `{"display_name":""}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "control character", body: `{"display_name":"a\nb"}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "wrong type", body: `{"display_name":["a"]}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "unknown field", body: `{"display_name":"a","name":"b"}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "unknown null field", body: `{"display_name":"a","description":null}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "duplicate field", body: `{"display_name":"a","display_name":"b"}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "query", target: "?scope=global", body: `{"display_name":"a"}`, err: workflowdefinition.ErrInvalidRequest},
		{name: "media type", mediaType: "text/plain", body: `{"display_name":"a"}`, err: errMediaType},
		{name: "too large", body: strings.Repeat(" ", maxUpdateBytes) + `{}`, err: workflowdefinition.ErrTooLarge},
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
