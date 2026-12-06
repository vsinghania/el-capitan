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

	requestBody, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, workerwire.MaxWorkerRequestBytes))
	var bodyLimitError *http.MaxBytesError
	if errors.As(err, &bodyLimitError) {
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "worker request exceeded 96 KiB")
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
