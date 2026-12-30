package elcapitan

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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

type engineConnection struct {
	endpoint           string
	apiKey             string
	insecureHTTPOrigin string
}

func newEngineHTTP(connection engineConnection) (engineHTTP, error) {
	if connection.insecureHTTPOrigin != "" {
		if err := validateInsecureHTTPOrigin(connection.insecureHTTPOrigin); err != nil {
			return engineHTTP{}, err
		}
	}
	endpoint := connection.endpoint
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.ForceQuery || strings.Contains(endpoint, "#") ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") {
		return engineHTTP{}, errors.New("service URL must be an HTTP or HTTPS base URL")
	}
	insecure := parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname())
	if insecure && (connection.insecureHTTPOrigin == "" || canonicalHTTPOrigin(parsed) != connection.insecureHTTPOrigin) {
		return engineHTTP{}, errors.New("a non-loopback engine endpoint requires HTTPS")
	}
	if !printableAPIKey(connection.apiKey) {
		return engineHTTP{}, errors.New("a valid API key is required")
	}
	httpClient := &http.Client{
		Timeout:       defaultAttemptTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if insecure {
		httpClient.Transport = newDirectTransport()
	}
	return engineHTTP{
		baseURL:    strings.TrimRight(parsed.String(), "/"),
		apiKey:     connection.apiKey,
		httpClient: httpClient,
	}, nil
}

// The default transport follows HTTP_PROXY, which would hand an unencrypted API
// key to a host other than the permitted origin.
func newDirectTransport() *http.Transport {
	transport := &http.Transport{}
	if defaultTransport, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = defaultTransport.Clone()
	}
	transport.Proxy = nil
	return transport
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
