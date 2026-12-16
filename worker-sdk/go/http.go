package workflow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const defaultAttemptTimeout = 5 * time.Second

type engineHTTP struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

func newEngineHTTP(endpoint, apiKey string) (engineHTTP, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.ForceQuery || strings.Contains(endpoint, "#") ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") {
		return engineHTTP{}, errors.New("service URL must be an HTTP or HTTPS base URL")
	}
	host := parsed.Hostname()
	if parsed.Scheme == "http" && !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
		return engineHTTP{}, errors.New("a non-loopback engine endpoint requires HTTPS")
	}
	if !printableAPIKey(apiKey) {
		return engineHTTP{}, errors.New("a valid API key is required")
	}
	return engineHTTP{
		baseURL: strings.TrimRight(parsed.String(), "/"),
		apiKey:  apiKey,
		httpClient: &http.Client{
			Timeout:       defaultAttemptTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func (transport engineHTTP) newRequest(ctx context.Context, method, path string, body []byte) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, transport.baseURL+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+transport.apiKey)
	return request, nil
}

// Read one extra byte so callers can distinguish an oversized body from an
// exact fit while classifying successes and failures under their own policy.
func readResponseBody(response *http.Response, limit int64) ([]byte, error) {
	defer response.Body.Close()
	return io.ReadAll(io.LimitReader(response.Body, limit+1))
}

func printableAPIKey(key string) bool {
	if key == "" || len(key) > 256 {
		return false
	}
	for _, character := range key {
		if character < 0x21 || character > 0x7e {
			return false
		}
	}
	return true
}

func (transport engineHTTP) redact(message string) string {
	return strings.ReplaceAll(message, transport.apiKey, "[redacted]")
}

func (transport engineHTTP) requestError(operation string, err error) error {
	if strings.Contains(err.Error(), transport.apiKey) {
		return fmt.Errorf("%s: %s", operation, transport.redact(err.Error()))
	}
	return fmt.Errorf("%s: %w", operation, err)
}
