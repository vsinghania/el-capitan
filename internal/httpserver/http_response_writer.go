package httpserver

import (
	"net/http"
)

type responseStatus struct {
	http.ResponseWriter
	status int
}

func (writer *responseStatus) WriteHeader(status int) {
	if writer.status == 0 {
		writer.status = status
		writer.ResponseWriter.WriteHeader(status)
	}
}

func (writer *responseStatus) Write(body []byte) (int, error) {
	if writer.status == 0 {
		writer.WriteHeader(http.StatusOK)
	}
	return writer.ResponseWriter.Write(body)
}

func (writer *responseStatus) Unwrap() http.ResponseWriter {
	return writer.ResponseWriter
}
