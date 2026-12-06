package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"

	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
)

const maxBodyBytes = 256 * 1024

func decodeSubmissionRequest(writer http.ResponseWriter, request *http.Request) (job.SubmitRequest, *requestError) {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return job.SubmitRequest{}, &requestError{
			status:  http.StatusUnsupportedMediaType,
			code:    "unsupported_media_type",
			message: "use application/json",
		}
	}
	raw, invalid := readSubmissionBody(writer, request)
	if invalid != nil {
		return job.SubmitRequest{}, invalid
	}
	input, invalid := decodeSubmissionBody(raw)
	if invalid != nil {
		return job.SubmitRequest{}, invalid
	}
	return job.SubmitRequest{
		Key:           request.Header.Get("Idempotency-Key"),
		Type:          input.Type,
		Input:         input.Input,
		CorrelationID: request.Header.Get("X-Correlation-ID"),
	}, nil
}

func readSubmissionBody(writer http.ResponseWriter, request *http.Request) ([]byte, *requestError) {
	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maxBodyBytes))
	if err == nil {
		return raw, nil
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return nil, &requestError{
			status:  http.StatusRequestEntityTooLarge,
			code:    "payload_too_large",
			message: "request body exceeded 256 KiB",
		}
	}
	return nil, &requestError{
		status:  http.StatusBadRequest,
		code:    "invalid_input",
		message: "request body could not be read",
	}
}

func decodeSubmissionBody(raw []byte) (submissionRequest, *requestError) {
	if _, err := jsondocument.Decode(raw); err != nil {
		return submissionRequest{}, &requestError{
			status:  http.StatusBadRequest,
			code:    "invalid_input",
			message: "request must contain one valid JSON document",
		}
	}
	var input submissionRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return submissionRequest{}, &requestError{
			status:  http.StatusBadRequest,
			code:    "invalid_input",
			message: "invalid submission fields",
		}
	}
	return input, nil
}

func inspectionIdentifier(request *http.Request) (string, error) {
	id := request.PathValue("id")
	// Chi matches RawPath when present. Decode that segment once, preserving
	// the previous router's identifier semantics without double-decoding Path.
	if request.URL.RawPath == "" {
		return id, nil
	}
	decoded, err := url.PathUnescape(id)
	if err != nil {
		return "", job.ErrInvalidRequest
	}
	return decoded, nil
}

type requestError struct {
	status  int
	code    string
	message string
}

type submissionRequest struct {
	Type  string          `json:"type"`
	Input json.RawMessage `json:"input"`
}
