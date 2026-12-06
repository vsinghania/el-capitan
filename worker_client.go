package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

type workerAPIClient struct {
	baseURL    string
	httpClient *http.Client
}

func newWorkerAPIClient(baseURL string) workerAPIClient {
	return workerAPIClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (client workerAPIClient) registerWorker(ctx context.Context, registration workerwire.Registration) error {
	status, err := client.postWithRetry(ctx, workerwire.RegisterPath, registration, nil)
	if err != nil {
		return err
	}
	if status != http.StatusNoContent {
		return fmt.Errorf("worker registration returned HTTP %d", status)
	}
	return nil
}

func (client workerAPIClient) claimDispatch(ctx context.Context, claimRequest workerwire.Claim) (*workerwire.Assignment, bool, error) {
	var assignment workerwire.Assignment
	status, err := client.postWithRetry(ctx, workerwire.ClaimPath, claimRequest, func(responseBody []byte) error {
		if err := json.Unmarshal(responseBody, &assignment); err != nil {
			return err
		}
		if assignment.TaskID != claimRequest.TaskID || assignment.Type != claimRequest.Type ||
			!identity.ValidDurableIdentifier(assignment.AttemptID) || !identity.ValidDurableIdentifier(assignment.JobID) ||
			assignment.FencingToken < 1 || assignment.DeadlineAt.IsZero() || len(assignment.Input) == 0 {
			return errors.New("invalid worker assignment")
		}
		return nil
	})
	if err != nil || status == http.StatusNoContent {
		return nil, false, err
	}
	if status != http.StatusOK {
		return nil, status == http.StatusBadRequest, fmt.Errorf("worker claim returned HTTP %d", status)
	}
	return &assignment, false, nil
}

func (client workerAPIClient) postWithRetry(ctx context.Context, path string, requestPayload any, decodeResponse func([]byte) error) (int, error) {
	var requestBody bytes.Buffer
	encoder := json.NewEncoder(&requestBody)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(requestPayload); err != nil {
		return 0, errors.New("worker request could not be encoded")
	}
	retryDelay := 200 * time.Millisecond
	for ctx.Err() == nil {
		status, retry := client.sendRequest(ctx, path, requestBody.Bytes(), decodeResponse)
		if !retry {
			return status, nil
		}
		pause(ctx, retryDelay)
		retryDelay = min(2*time.Second, retryDelay*2)
	}
	return 0, ctx.Err()
}

func (client workerAPIClient) sendRequest(ctx context.Context, path string, requestBody []byte, decodeResponse func([]byte) error) (int, bool) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+path, bytes.NewReader(requestBody))
	if err != nil {
		return 0, false
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.httpClient.Do(request)
	if err != nil {
		return 0, true
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, 1024*1024+1))
	if err != nil || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		return response.StatusCode, true
	}
	if response.StatusCode == http.StatusOK && decodeResponse != nil {
		if len(responseBody) > 1024*1024 || decodeResponse(responseBody) != nil {
			return response.StatusCode, true
		}
	}
	return response.StatusCode, false
}

func pause(ctx context.Context, duration time.Duration) {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
