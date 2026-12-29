package rabbitmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/vsinghania/el-capitan/internal/provisioning"
)

const maxResponseBytes = 4 << 20

// managementClient sends bounded requests to the RabbitMQ Management HTTP API.
// Its errors name the operation and status only, because URLs and bodies can
// identify users or contain credentials.
type managementClient struct {
	endpoint string
	username string
	password string
	client   *http.Client
}

func newManagementClient(endpoint *url.URL, username, password string) *managementClient {
	return &managementClient{
		endpoint: strings.TrimSuffix(endpoint.String(), "/"),
		username: username,
		password: password,
		client: &http.Client{
			// A redirect could send the management credentials elsewhere.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// call returns the status when it is one of the accepted ones. It decodes a 200
// response into target.
func (management *managementClient) call(ctx context.Context, operation, method, path string, body, target any, accepted ...int) (int, error) {
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		payload = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, management.endpoint+path, payload)
	if err != nil {
		return 0, unavailable(operation, "invalid request")
	}
	request.SetBasicAuth(management.username, management.password)
	request.Header.Set("Content-Type", "application/json")
	response, err := management.client.Do(request)
	if err != nil {
		return 0, unavailable(operation, transportFailure(err))
	}
	defer response.Body.Close()
	if !slices.Contains(accepted, response.StatusCode) {
		return 0, unavailable(operation, fmt.Sprintf("status %d", response.StatusCode))
	}
	if target == nil || response.StatusCode != http.StatusOK {
		return response.StatusCode, nil
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(target); err != nil {
		return 0, unavailable(operation, "unreadable response")
	}
	return response.StatusCode, nil
}

func transportFailure(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timed out"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "connection failed"
	}
}

func unavailable(operation, reason string) error {
	return fmt.Errorf("%w: %s: %s", provisioning.ErrBrokerUnavailable, operation, reason)
}
