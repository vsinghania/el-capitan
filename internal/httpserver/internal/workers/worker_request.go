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

func readRequest(writer http.ResponseWriter, request *http.Request, target any) bool {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(writer, http.StatusUnsupportedMediaType, "unsupported_media_type", "use application/json")
		return false
	}

	raw, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, workerwire.MaxBody))
	var oversized *http.MaxBytesError
	if errors.As(err, &oversized) {
		writeError(writer, http.StatusRequestEntityTooLarge, "payload_too_large", "worker request exceeded 96 KiB")
		return false
	}
	if err == nil {
		_, err = jsondocument.Decode(raw)
	}
	if err != nil || json.Unmarshal(raw, target, json.RejectUnknownMembers(true)) != nil {
		writeError(writer, http.StatusBadRequest, "invalid_request", "invalid worker request")
		return false
	}
	return true
}
