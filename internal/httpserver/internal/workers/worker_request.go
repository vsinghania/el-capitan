package workers

import (
	json "encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"

	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

func decodeWorkerRequest(writer http.ResponseWriter, request *http.Request, workerRequest any) bool {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(writer, http.StatusUnsupportedMediaType, "unsupported_media_type", "use application/json")
		return false
	}

	maxBytes := int64(workerwire.MaxWorkerRequestBytes)
	switch request.URL.Path {
	case workerwire.CheckpointPath:
		maxBytes = workerwire.CheckpointBodyLimit
	case workerwire.SuspendPath:
		maxBytes = workerwire.SuspensionBodyLimit
	}
	requestBody, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maxBytes))
	var bodyLimitError *http.MaxBytesError
	if errors.As(err, &bodyLimitError) {
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "worker request exceeded size limit")
		return false
	}
	if err == nil {
		_, err = jsondocument.Decode(requestBody)
	}
	if err != nil || json.Unmarshal(requestBody, workerRequest, json.RejectUnknownMembers(true)) != nil {
		writeError(writer, http.StatusBadRequest, "invalid_request", "invalid worker request")
		return false
	}
	return true
}
